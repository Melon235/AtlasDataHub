"""Warehouse writer adapters. A publication lease spans DDL, control commit and undo."""

import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, closing, contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from threading import RLock
from types import MappingProxyType
from typing import Any, Protocol
from uuid import UUID, uuid4

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus
from pydantic import PrivateAttr

from services.control_plane.schemas.physical_names import SHADOW_LIVE_PREFIX
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    ShadowSwapReceipt,
    WarehouseSwapOperations,
    table_parts,
)
from services.control_plane.services.shadow_swap_service import (
    WarehouseShadowSwapper as WarehouseShadowSwapper,
)


def _names(staging: str, target: str, token: str) -> str:
    table_parts(staging, "staging_derived")
    _, base = table_parts(target, "derived")
    if not isinstance(token, str) or not re.fullmatch("[a-z0-9_]{1,32}", token):
        raise ShadowSwapError("SWAP_EXECUTION_FAILED")
    suffix = "__prev_" + token
    name = "staging_derived." + base[: 63 - len(suffix)] + suffix
    if name == staging:
        raise ShadowSwapError("SWAP_EXECUTION_FAILED")
    return name


TableData = tuple[tuple[str, ...], tuple[tuple[Any, ...], ...]]


def _freeze(cell: Any) -> Any:
    if isinstance(cell, Mapping):
        return MappingProxyType({_freeze(k): _freeze(v) for k, v in cell.items()})
    if isinstance(cell, (tuple, list)):
        return tuple(_freeze(v) for v in cell)
    if cell is None or isinstance(cell, (str, int, float, bytes, Decimal, UUID, date)):
        return cell
    raise ValueError("Unsupported warehouse cell")


class InMemoryWarehouseShadowSwapper:
    def __init__(
        self,
        *,
        on_before_swap: Callable[[], None] | None = None,
        on_after_swap: Callable[[], None] | None = None,
    ) -> None:
        self._writer = RLock()
        self._state = RLock()
        self._tables: dict[str, tuple[str | None, TableData, str | None]] = {}
        self._uncertain: set[str] = set()
        self._pending: set[str] = set()
        self.on_before_swap = on_before_swap
        self.on_after_swap = on_after_swap

    @contextmanager
    def serialized(
        self, *, staging_table: str, target_derived_table: str, trace_id: str
    ) -> Iterator[WarehouseSwapOperations]:
        with self._writer:
            if target_derived_table in self._uncertain:
                raise ShadowSwapError("COMPENSATION_REQUIRED")
            if target_derived_table in self._pending:
                raise ShadowSwapError("SWAP_LOCK_TIMEOUT")
            self._pending.add(target_derived_table)
            try:
                yield self
            except ShadowSwapError as exc:
                if exc.reason_code == "COMPENSATION_REQUIRED":
                    self._uncertain.add(target_derived_table)
                raise
            finally:
                self._pending.remove(target_derived_table)

    def _put(
        self,
        name: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        quality_seal: str | None = None,
    ) -> None:
        data: TableData = tuple(columns), tuple(tuple(_freeze(v) for v in row) for row in rows)
        if not all(isinstance(col, str) for col in data[0]) or any(
            len(row) != len(data[0]) for row in data[1]
        ):
            raise ValueError("Invalid warehouse row")
        with self._writer, self._state:
            self._tables[name] = None, data, quality_seal

    def put_staging_table(
        self,
        name: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[Any]],
        *,
        quality_seal: str | None = None,
    ) -> None:
        table_parts(name, "staging_derived")
        self._put(name, columns, rows, quality_seal)

    @contextmanager
    def inspect_staging(self, name: str) -> Iterator[TableData]:
        table_parts(name, "staging_derived")
        with self._writer, self._state:
            if name not in self._tables:
                raise ShadowSwapError("STAGING_TABLE_MISSING")
            yield self._tables[name][1]

    def put_live_table(
        self, name: str, columns: Sequence[str], rows: Sequence[Sequence[Any]]
    ) -> None:
        table_parts(name, "derived")
        self._put(name, columns, rows)

    def read_live_table(self, name: str) -> TableData:
        table_parts(name, "derived")
        with self._writer, self._state:
            if name in self._pending:
                raise ShadowSwapError("SWAP_LOCK_TIMEOUT")
            if name in self._uncertain:
                raise ShadowSwapError("COMPENSATION_REQUIRED")
            if name not in self._tables:
                raise ShadowSwapError("SWAP_EXECUTION_FAILED")
            return self._tables[name][1]

    def list_live_tables(self) -> tuple[str, ...]:
        with self._writer, self._state:
            return tuple(sorted(k for k in self._tables if k.startswith("derived.")))

    def atomic_swap(
        self,
        *,
        staging_table: str,
        target_derived_table: str,
        swap_token: str,
        quality_seal: str | None = None,
    ) -> ShadowSwapReceipt:
        retired = _names(staging_table, target_derived_table, swap_token)
        with self._writer:
            if self.on_before_swap:
                self.on_before_swap()
            with self._state:
                if staging_table not in self._tables:
                    raise ShadowSwapError("STAGING_TABLE_MISSING")
                _, candidate, seal = self._tables[staging_table]
                if quality_seal is not None and seal != quality_seal:
                    raise QualityGateFailedError("MASKING_NOT_VERIFIED")
                if not candidate[1]:
                    raise QualityGateFailedError("EMPTY_STAGING_TABLE")
                old = self._tables.get(target_derived_table)
                if retired in self._tables:
                    raise ShadowSwapError("SWAP_EXECUTION_FAILED")
                receipt = ShadowSwapReceipt(
                    staging_table=staging_table,
                    target_derived_table=target_derived_table,
                    swap_token=swap_token,
                    retired_table=retired if old else None,
                    swapped_at=datetime.now(UTC),
                )
                if old:
                    self._tables[retired] = old
                del self._tables[staging_table]
                self._tables[target_derived_table] = swap_token, candidate, seal
            try:
                if self.on_after_swap:
                    self.on_after_swap()
            except BaseException:
                self.rollback_swap(receipt)
                raise
            return receipt

    def rollback_swap(self, receipt: ShadowSwapReceipt) -> None:
        stage, live, retired = (
            receipt.staging_table,
            receipt.target_derived_table,
            receipt.retired_table,
        )
        expected = _names(stage, live, receipt.swap_token)
        with self._writer, self._state:
            current = self._tables.get(live)
            if (
                not current
                or current[0] != receipt.swap_token
                or stage in self._tables
                or retired != (expected if expected in self._tables else None)
            ):
                raise ShadowSwapError("COMPENSATION_REQUIRED")
            self._tables[stage] = None, current[1], current[2]
            del self._tables[live]
            if retired:
                self._tables[live] = self._tables.pop(retired)


class _Cursor(Protocol):
    def execute(
        self, query: sql.SQL | sql.Composed, params: Sequence[object] | None = None, /
    ) -> object: ...
    def fetchone(self) -> tuple[Any, ...] | None: ...


class _Info(Protocol):
    @property
    def transaction_status(self) -> TransactionStatus: ...


class WarehouseWriterConnection(Protocol):
    @property
    def autocommit(self) -> bool: ...
    @property
    def info(self) -> _Info: ...
    def cursor(self) -> AbstractContextManager[_Cursor]: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


@contextmanager
def _transaction(conn: WarehouseWriterConnection) -> Iterator[_Cursor]:
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql.SQL("SET LOCAL lock_timeout = {}").format(sql.Literal("2000ms")))
            cursor.execute(
                sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal("5000ms"))
            )
            cursor.execute(sql.SQL("SET LOCAL search_path TO pg_catalog, pg_temp"))
            cursor.execute(
                sql.SQL(
                    "SELECT current_database(), current_user, session_user, current_setting('transaction_read_only')"
                )
            )
            identity = cursor.fetchone()
            if (
                not identity
                or len(identity) != 4
                or identity[0] != "warehouse"
                or "warehouse_ro" in identity[1:3]
                or identity[3] != "off"
            ):
                raise ShadowSwapError("SWAP_EXECUTION_FAILED")
            yield cursor
        try:
            conn.commit()
        except (psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled):
            raise
        except psycopg.OperationalError:
            # The server may have committed before the acknowledgement was lost.
            raise ShadowSwapError("COMPENSATION_REQUIRED") from None
    except BaseException as exc:
        try:
            conn.rollback()
        except psycopg.Error:
            if isinstance(exc, ShadowSwapError) and exc.reason_code == "COMPENSATION_REQUIRED":
                raise ShadowSwapError("COMPENSATION_REQUIRED") from None
            raise ShadowSwapError("SWAP_EXECUTION_FAILED") from None
        if isinstance(exc, (psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled)):
            raise ShadowSwapError("SWAP_LOCK_TIMEOUT") from None
        if isinstance(exc, psycopg.Error):
            raise ShadowSwapError("SWAP_EXECUTION_FAILED") from None
        raise


def _relation(c: _Cursor, table: str) -> int | None:
    c.execute(
        sql.SQL(
            "SELECT c.oid, c.relkind, EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid OR i.inhrelid = c.oid) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=%s AND c.relname=%s"
        ),
        tuple(table.split(".")),
    )
    row = c.fetchone()
    if row is None:
        return None
    if row[1:] != ("r", False):
        raise ShadowSwapError("SWAP_EXECUTION_FAILED")
    return int(row[0])


def _ident(table: str) -> sql.Identifier:
    return sql.Identifier(*table.split("."))


def _move(c: _Cursor, source: str, destination: str) -> None:
    src_schema, name = source.split(".")
    schema, dest_name = destination.split(".")
    # SET SCHEMA retains the old basename. Avoid both the incoming table and
    # unrelated occupants when the intermediate name is already taken.
    if _relation(c, f"{schema}.{name}") is not None:
        tmp = "_swap_" + uuid4().hex
        c.execute(
            sql.SQL("ALTER TABLE {} RENAME TO {}").format(_ident(source), sql.Identifier(tmp))
        )
        source, name = f"{src_schema}.{tmp}", tmp
    c.execute(
        sql.SQL("ALTER TABLE {} SET SCHEMA {}").format(_ident(source), sql.Identifier(schema))
    )
    if name != dest_name:
        c.execute(
            sql.SQL("ALTER TABLE {} RENAME TO {}").format(
                sql.Identifier(schema, name), sql.Identifier(dest_name)
            )
        )


def _live_acl(c: _Cursor, live: str) -> None:
    c.execute(sql.SQL("REVOKE ALL ON TABLE {} FROM warehouse_ro").format(_ident(live)))
    c.execute(sql.SQL("REVOKE ALL ON TABLE {} FROM PUBLIC").format(_ident(live)))
    c.execute(sql.SQL("GRANT SELECT ON TABLE {} TO warehouse_ro").format(_ident(live)))


def _private_acl(c: _Cursor, table: str) -> None:
    c.execute(sql.SQL("REVOKE ALL ON TABLE {} FROM PUBLIC, warehouse_ro").format(_ident(table)))


def _private_stage_comment(c: _Cursor, oid: int) -> str | None:
    # All explicit third-party grants survive SET SCHEMA, including column SELECT.
    c.execute(
        sql.SQL("""SELECT pg_catalog.obj_description(c.oid, 'pg_class')
                        FROM pg_catalog.pg_class c
                        WHERE c.oid = %s::oid AND c.relowner = current_user::regrole
                        AND NOT EXISTS (
                            SELECT 1 FROM pg_catalog.aclexplode(c.relacl) acl
                            WHERE acl.grantee <> c.relowner
                            UNION ALL
                            SELECT 1 FROM pg_catalog.pg_attribute a,
                                LATERAL pg_catalog.aclexplode(a.attacl) acl
                            WHERE a.attrelid = c.oid AND acl.grantee <> c.relowner
                        )"""),
        (oid,),
    )
    row = c.fetchone()
    if row is None or len(row) != 1 or (row[0] is not None and not isinstance(row[0], str)):
        raise QualityGateFailedError("MASKING_NOT_VERIFIED")
    return row[0]


class _PgReceipt(ShadowSwapReceipt):
    # Session-local recovery witness; never part of the public or persisted result.
    _oids: tuple[int, int | None] = PrivateAttr()
    _seal: str | None = PrivateAttr(default=None)
    _live_marker: str | None = PrivateAttr(default=None)


class _PgOperations:
    def __init__(self, connection: WarehouseWriterConnection, trace_id: str) -> None:
        self._conn = connection
        self._trace_id = trace_id

    def atomic_swap(
        self,
        *,
        staging_table: str,
        target_derived_table: str,
        swap_token: str,
        quality_seal: str | None = None,
    ) -> ShadowSwapReceipt:
        retired = _names(staging_table, target_derived_table, swap_token)
        with _transaction(self._conn) as c:
            if _relation(c, staging_table) is None:
                raise ShadowSwapError("STAGING_TABLE_MISSING")
            c.execute(
                sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(_ident(staging_table))
            )
            new_oid = _relation(c, staging_table)
            if new_oid is None:
                raise ShadowSwapError("STAGING_TABLE_MISSING")
            if quality_seal is not None and _private_stage_comment(c, new_oid) != quality_seal:
                raise QualityGateFailedError("MASKING_NOT_VERIFIED")
            c.execute(
                sql.SQL("SELECT EXISTS (SELECT 1 FROM ONLY {})").format(_ident(staging_table))
            )
            if c.fetchone() != (True,):
                raise QualityGateFailedError("EMPTY_STAGING_TABLE")
            old_oid = _relation(c, target_derived_table)
            if _relation(c, retired) is not None:
                raise ShadowSwapError("SWAP_EXECUTION_FAILED")
            if old_oid is not None:
                c.execute(
                    sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(
                        _ident(target_derived_table)
                    )
                )
                if _relation(c, target_derived_table) != old_oid:
                    raise ShadowSwapError("SWAP_EXECUTION_FAILED")
                _move(c, target_derived_table, retired)
                _private_acl(c, retired)
            _move(c, staging_table, target_derived_table)
            marker = None
            if quality_seal is not None:
                marker = SHADOW_LIVE_PREFIX + self._trace_id + ":" + swap_token
                c.execute(
                    sql.SQL("COMMENT ON TABLE {} IS {}").format(
                        _ident(target_derived_table), sql.Literal(marker)
                    )
                )
            _live_acl(c, target_derived_table)
            receipt = _PgReceipt(
                swap_token=swap_token,
                staging_table=staging_table,
                target_derived_table=target_derived_table,
                retired_table=retired if old_oid is not None else None,
                swapped_at=datetime.now(UTC),
            )
            receipt._oids = new_oid, old_oid
            receipt._seal = quality_seal
            receipt._live_marker = marker
        return receipt

    def rollback_swap(self, receipt: ShadowSwapReceipt) -> None:
        live, stage, retired = (
            receipt.target_derived_table,
            receipt.staging_table,
            receipt.retired_table,
        )
        expected = _names(stage, live, receipt.swap_token)
        if not isinstance(receipt, _PgReceipt) or retired != (
            expected if receipt._oids[1] is not None else None
        ):
            raise ShadowSwapError("COMPENSATION_REQUIRED")
        with _transaction(self._conn) as c:
            c.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(_ident(live)))
            if retired:
                c.execute(
                    sql.SQL("LOCK TABLE ONLY {} IN ACCESS EXCLUSIVE MODE").format(_ident(retired))
                )
            if (
                _relation(c, stage) is not None
                or (_relation(c, live), _relation(c, expected)) != receipt._oids
            ):
                raise ShadowSwapError("COMPENSATION_REQUIRED")
            if receipt._live_marker is not None:
                c.execute(
                    sql.SQL("SELECT pg_catalog.obj_description(%s::oid, 'pg_class')"),
                    (receipt._oids[0],),
                )
                if c.fetchone() != (receipt._live_marker,):
                    raise ShadowSwapError("COMPENSATION_REQUIRED")
            _move(c, live, stage)
            _private_acl(c, stage)
            if receipt._seal is not None:
                c.execute(
                    sql.SQL("COMMENT ON TABLE {} IS {}").format(
                        _ident(stage), sql.Literal(receipt._seal)
                    )
                )
            if retired:
                _move(c, retired, live)
                _live_acl(c, live)


class PostgresWarehouseShadowSwapper:
    """The factory transfers ownership of a fresh, non-pooled writer session."""

    def __init__(self, connection_factory: Callable[[], WarehouseWriterConnection]) -> None:
        self._connect = connection_factory

    @contextmanager
    def serialized(
        self, *, staging_table: str, target_derived_table: str, trace_id: str
    ) -> Iterator[WarehouseSwapOperations]:
        table_parts(staging_table, "staging_derived")
        table_parts(target_derived_table, "derived")
        try:
            conn = self._connect()
        except psycopg.Error:
            raise ShadowSwapError("SWAP_EXECUTION_FAILED") from None
        with closing(conn):
            if conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
                raise ShadowSwapError("SWAP_EXECUTION_FAILED")
            with _transaction(conn) as c:
                for key in sorted((staging_table, target_derived_table, "trace:" + trace_id)):
                    c.execute(
                        sql.SQL(
                            "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtextextended(%s, 0))"
                        ),
                        ("atlasdh:swap:" + key,),
                    )
            # Session locks survive both DDL commits and are released on close.
            yield _PgOperations(conn, trace_id)

    def atomic_swap(
        self,
        *,
        staging_table: str,
        target_derived_table: str,
        swap_token: str,
        quality_seal: str | None = None,
    ) -> ShadowSwapReceipt:
        _names(staging_table, target_derived_table, swap_token)
        with self.serialized(
            staging_table=staging_table,
            target_derived_table=target_derived_table,
            trace_id=swap_token,
        ) as op:
            return op.atomic_swap(
                staging_table=staging_table,
                target_derived_table=target_derived_table,
                swap_token=swap_token,
                quality_seal=quality_seal,
            )

    def rollback_swap(self, receipt: ShadowSwapReceipt) -> None:
        with self.serialized(
            staging_table=receipt.staging_table,
            target_derived_table=receipt.target_derived_table,
            trace_id=receipt.swap_token,
        ) as op:
            op.rollback_swap(receipt)
