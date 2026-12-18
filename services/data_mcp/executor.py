"""Cancellable warehouse reads. Only the compiler's ALLOW output enters the driver."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager
from threading import RLock, Thread
from time import monotonic
from types import MappingProxyType
from typing import Any, Protocol, Self, TypeVar

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from pydantic import Field, ValidationError, field_serializer, model_validator
from pydantic_core import to_json, to_jsonable_python

from services.control_plane.schemas.contracts import (
    CompiledSqlDecision,
    FrozenContractModel,
    SqlDecisionOutcome,
)
from services.control_plane.schemas.physical_names import SHADOW_LIVE_PREFIX


class WarehouseExecutionError(RuntimeError):
    reason_code = "WAREHOUSE_EXECUTION_FAILURE"

    def __init__(self) -> None:
        super().__init__(self.reason_code)


class WarehouseTimeoutError(WarehouseExecutionError):
    reason_code = "WAREHOUSE_TIMEOUT"


class QueryCancelledError(WarehouseExecutionError):
    reason_code = "QUERY_CANCELLED"


class StaleAuthorizationEpochError(WarehouseExecutionError):
    reason_code = "STALE_AUTHORIZATION_EPOCH"


class BackpressureRejectedError(WarehouseExecutionError):
    reason_code = "BACKPRESSURE_REJECTED"


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(v) for key, v in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    return value


def _wire(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _wire(v) for key, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_wire(v) for v in value]
    return to_jsonable_python(value, bytes_mode="base64", inf_nan_mode="strings")


class WarehouseQueryResult(FrozenContractModel):
    columns: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]
    row_count: int = Field(ge=0)
    truncated_by_bytes: bool = False
    elapsed_ms: float = Field(ge=0)

    @model_validator(mode="after")
    def _seal(self) -> Self:
        if self.row_count != len(self.rows) or any(
            len(row) != len(self.columns) for row in self.rows
        ):
            raise ValueError("Invalid warehouse result dimensions")
        object.__setattr__(self, "rows", _freeze(_wire(self.rows)))
        return self

    @field_serializer("rows")
    def _serialize_rows(self, rows: tuple[tuple[Any, ...], ...]) -> Any:
        return _wire(rows)


class CancelHandle:
    """One-shot notification. A callback registered after cancellation runs immediately."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._cancelled = False
        self._callbacks: set[Callable[[], None]] = set()

    @property
    def cancelled(self) -> bool:
        with self._lock:
            return self._cancelled

    def check(self) -> None:
        if self.cancelled:
            raise QueryCancelledError()

    def register(self, callback: Callable[[], None]) -> Callable[[], None]:
        with self._lock:
            if self._cancelled:
                callback()
            else:
                self._callbacks.add(callback)

        def unregister() -> None:
            with self._lock:
                self._callbacks.discard(callback)

        return unregister

    def cancel(self) -> None:
        with self._lock:
            if self._cancelled:
                return
            self._cancelled = True
            callbacks = self._callbacks.copy()
            self._callbacks.clear()
            for callback in callbacks:
                callback()


class WarehouseReadOnlyExecutor(Protocol):
    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult: ...


class _Column(Protocol):
    @property
    def name(self) -> str: ...


class _Cursor(Protocol):
    @property
    def description(self) -> Sequence[_Column] | None: ...
    def execute(self, query: sql.SQL | sql.Composed, /) -> object: ...
    def fetchone(self) -> tuple[Any, ...] | None: ...


class _Info(Protocol):
    @property
    def transaction_status(self) -> TransactionStatus: ...


class WarehouseConnection(Protocol):
    @property
    def autocommit(self) -> bool: ...
    @property
    def info(self) -> _Info: ...
    def cursor(self, name: str, /) -> AbstractContextManager[_Cursor]: ...
    def cancel_safe(self, *, timeout: float) -> None: ...
    def close(self) -> None: ...


T = TypeVar("T")


async def settle(task: asyncio.Task[T]) -> None:
    """A cancelled owner keeps its lease until the child/driver actually finishes."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
        except Exception:
            break
    if not task.cancelled():
        task.exception()  # observe the child; the owner propagates its original error


_EXACT_NUMBERS = frozenset(
    psycopg.adapters.types[name].oid for name in ("int2", "int4", "int8", "numeric")
)


def _cursor_rows(cursor: _Cursor, limit: int, handle: CancelHandle) -> Iterator[tuple[Any, ...]]:
    """Amortize server-cursor FETCH on narrow numeric pages only."""
    columns = cursor.description
    if (
        isinstance(cursor, psycopg.ServerCursor)
        and columns
        and len(columns) <= 4
        and all(getattr(c, "type_code", None) in _EXACT_NUMBERS for c in columns)
    ):
        # At most 16 rows (64 numeric cells) in flight. Never prefetch arbitrary
        # strings, binary fields, or unknown types. The caller checks each row's bytes.
        while limit:
            handle.check()
            chunk = cursor.fetchmany(min(16, limit))
            if not chunk:
                return
            for row in chunk:
                handle.check()
                yield row
            limit -= len(chunk)
        return
    for _ in range(limit):
        handle.check()
        row = cursor.fetchone()
        if row is None:
            return
        yield row


class PostgresWarehouseReadOnlyExecutor:
    """The factory transfers ownership of a fresh, bounded-connect-time connection."""

    def __init__(
        self,
        connection_factory: Callable[[], WarehouseConnection],
        *,
        verify_publications: Callable[[tuple[tuple[str, str, str], ...]], None] | None = None,
    ) -> None:
        self._connect = connection_factory
        self._verify_publications = verify_publications

    @contextmanager
    def _connection(self, handle: CancelHandle) -> Iterator[WarehouseConnection]:
        with ExitStack() as cleanup:
            conn = self._connect()
            cleanup.callback(conn.close)
            # Older libpq silently falls back to a blocking cancellation with no deadline.
            if not psycopg.capabilities.has_cancel_safe() or not callable(
                getattr(conn, "cancel_safe", None)
            ):
                raise WarehouseExecutionError()
            transport = None
            if isinstance(conn, psycopg.Connection):
                # Retain our own descriptor while the worker owns libpq. Interrupting
                # the original stream also wakes fetch/close on a lost network path.
                transport = cleanup.enter_context(
                    socket.fromfd(conn.fileno(), socket.AF_INET, socket.SOCK_STREAM)
                )

            def interrupt() -> None:
                try:
                    conn.cancel_safe(timeout=1.0)
                except psycopg.Error:
                    # The out-of-band cancel connection may itself have timed out.
                    pass
                finally:
                    if transport is not None:
                        try:
                            transport.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            # A disconnected stream also wakes the local reader.
                            pass

            canceller = Thread(target=interrupt, name="warehouse-cancel")
            unregister = handle.register(canceller.start)
            try:
                handle.check()
                yield conn
            finally:
                unregister()
                if canceller.ident is not None:
                    canceller.join()

    def _read(
        self, decision: CompiledSqlDecision, budget: int, handle: CancelHandle
    ) -> WarehouseQueryResult:
        start = monotonic()
        assert decision.compiled_sql is not None and decision.applied_limit is not None
        try:
            handle.check()
            with self._connection(handle) as conn:
                if conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
                    raise WarehouseExecutionError()
                try:
                    with conn.cursor("") as setup:
                        setup.execute(sql.SQL("SET TRANSACTION READ ONLY"))
                        setup.execute(
                            sql.SQL("SET LOCAL statement_timeout = {}").format(
                                sql.Literal(decision.enforced_timeout_ms)
                            )
                        )
                        setup.execute(sql.SQL("SET LOCAL search_path TO pg_catalog, pg_temp"))
                        setup.execute(
                            sql.SQL("SELECT current_user, session_user, current_database()")
                        )
                        if setup.fetchone() != ("warehouse_ro", "warehouse_ro", "warehouse"):
                            raise WarehouseExecutionError()
                        publications = []
                        for table in sorted(decision.referenced_tables):
                            # Pin the exact relation whose marker and rows we read. A rename
                            # cannot interleave these statements at READ COMMITTED.
                            setup.execute(
                                sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(
                                    sql.Identifier(*table.split("."))
                                )
                            )
                            setup.execute(
                                sql.SQL(
                                    "SELECT pg_catalog.obj_description(pg_catalog.to_regclass({}), 'pg_class')"
                                ).format(sql.Literal(table))
                            )
                            record = setup.fetchone()
                            if record is None or len(record) != 1:
                                raise WarehouseExecutionError()
                            marker = record[0]
                            if isinstance(marker, str) and marker.startswith("atlasdh:"):
                                if not marker.startswith(SHADOW_LIVE_PREFIX):
                                    raise StaleAuthorizationEpochError()
                                trace, sep, token = marker.removeprefix(
                                    SHADOW_LIVE_PREFIX
                                ).partition(":")
                                if not trace or not sep or not token:
                                    raise StaleAuthorizationEpochError()
                                publications.append((table, trace, token))
                    if publications:
                        if self._verify_publications is None:
                            raise StaleAuthorizationEpochError()
                        self._verify_publications(tuple(publications))
                    with conn.cursor("atlasdh_read") as cursor:
                        handle.check()
                        cursor.execute(sql.SQL(decision.compiled_sql))
                        if cursor.description is None:
                            raise WarehouseExecutionError()
                        columns = tuple(c.name for c in cursor.description)
                        rows: list[tuple[Any, ...]] = []
                        used = 0
                        truncated = False
                        for row in _cursor_rows(cursor, decision.applied_limit, handle):
                            wire_row = tuple(_wire(row))
                            used += len(to_json(wire_row)) + bool(rows)
                            if used > budget:
                                truncated = True
                                break
                            rows.append(wire_row)
                    handle.check()
                except psycopg.errors.QueryCanceled as exc:
                    if handle.cancelled:
                        raise QueryCancelledError() from None
                    if "statement timeout" in (exc.diag.message_primary or str(exc)).lower():
                        handle.cancel()
                        raise WarehouseTimeoutError() from None
                    raise QueryCancelledError() from None
            elapsed = round((monotonic() - start) * 1000, 3)
            # Include column names, metadata, delimiters, and the UTF-8 width of
            # each value. A column header alone may exceed the caller's budget.
            header = WarehouseQueryResult(columns=columns, rows=(), row_count=0, elapsed_ms=elapsed)
            overhead = len(header.model_dump_json().encode())
            used = sum(len(to_json(row)) for row in rows) + max(0, len(rows) - 1)
            while rows and overhead + used + len(str(len(rows))) - 1 > budget:
                used -= len(to_json(rows.pop())) + bool(rows)
                truncated = True
            result = WarehouseQueryResult(
                columns=columns,
                rows=tuple(rows),
                row_count=len(rows),
                truncated_by_bytes=truncated,
                elapsed_ms=elapsed,
            )
            if len(result.model_dump_json().encode()) > budget:
                raise WarehouseExecutionError()
            return result
        except WarehouseExecutionError:
            raise
        except (TimeoutError, psycopg.errors.ConnectionTimeout):
            handle.cancel()
            raise WarehouseTimeoutError() from None
        except Exception:
            if handle.cancelled:
                raise QueryCancelledError() from None
            raise WarehouseExecutionError() from None

    async def execute(
        self,
        *,
        decision: CompiledSqlDecision,
        cancel_handle: CancelHandle,
        max_payload_bytes: int = 262144,
    ) -> WarehouseQueryResult:
        if (
            not isinstance(decision, CompiledSqlDecision)
            or decision.outcome != SqlDecisionOutcome.ALLOW
            or not decision.compiled_sql
            or decision.applied_limit is None
            or max_payload_bytes < 1
        ):
            raise WarehouseExecutionError()
        try:
            decision = CompiledSqlDecision.model_validate(decision)
        except ValidationError:
            raise WarehouseExecutionError() from None
        cancel_handle.check()
        worker = asyncio.create_task(
            asyncio.to_thread(self._read, decision, max_payload_bytes, cancel_handle)
        )
        try:
            async with asyncio.timeout(decision.enforced_timeout_ms / 1000):
                result = await asyncio.shield(worker)
                cancel_handle.check()
                return result
        except (asyncio.CancelledError, TimeoutError) as exc:
            try:
                cancel_handle.cancel()
            finally:
                await settle(worker)
            if isinstance(exc, TimeoutError):
                raise WarehouseTimeoutError() from None
            raise
