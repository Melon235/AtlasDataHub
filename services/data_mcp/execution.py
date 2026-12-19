"""Compile, audit, execute and publish using fresh control-plane authorization snapshots."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Lock
from typing import Literal, ParamSpec, TypeVar

from pydantic import Field

from services.control_plane.repositories.errors import (
    EntityNotFoundError,
    MissingDomainEpochError,
    PersistenceNotConfiguredError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ColumnMaskingRule,
    CompiledSqlDecision,
    FrozenContractModel,
    Principal,
    SqlDecisionOutcome,
)
from services.control_plane.services.transactions import atomic
from services.data_mcp.cache import (
    InMemorySqlCache,
    ScopedSingleFlight,
    SqlCacheBackend,
    build_scoped_sql_cache_key,
)
from services.data_mcp.catalog import read_policy_context
from services.data_mcp.executor import (
    BackpressureRejectedError,
    CancelHandle,
    QueryCancelledError,
    StaleAuthorizationEpochError,
    WarehouseExecutionError,
    WarehouseQueryResult,
    WarehouseReadOnlyExecutor,
    WarehouseTimeoutError,
    settle,
)
from services.data_mcp.policy_compiler import (
    PolicyCompilationContext,
    PolicyCompiler,
    build_sql_decision_audit,
)
from services.data_mcp.shared_cache import RedisSqlCache

P = ParamSpec("P")
T = TypeVar("T")


async def _in_worker(fn: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    task = asyncio.create_task(asyncio.to_thread(fn, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await settle(task)
        raise


class SqlAuthorizationDeniedError(WarehouseExecutionError):
    reason_code = "AUTHORIZATION_DENIED"


class ExecutionEngineConfig(FrozenContractModel):
    global_max_concurrency: int = Field(default=16, ge=1)
    per_principal_max_concurrency: int = Field(default=4, ge=1)
    queue_wait_timeout_seconds: float = Field(default=0.5, gt=0)
    max_payload_bytes: int = Field(default=262144, ge=1)
    cache_ttl_seconds: float = Field(default=30, gt=0)
    max_limit: int = Field(default=1000, ge=1, le=10000)


CacheStatus = Literal["HIT", "MISS", "BYPASSED"]


class GovernedSqlOutcome(FrozenContractModel):
    decision: CompiledSqlDecision
    status: Literal["OK", "DENIED", "ERROR"]
    reason_code: str
    cache_status: CacheStatus
    result: WarehouseQueryResult | None = None


class InFlightQueryRegistry:
    """Logical requests, including waiters. An administrative cancel targets one trace."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._entries: dict[str, tuple[str, CancelHandle]] = {}

    @property
    def active_count(self) -> int:
        with self._lock:
            return len(self._entries)

    def register(self, trace_id: str, principal_id: str, handle: CancelHandle) -> None:
        with self._lock:
            if trace_id in self._entries:
                raise WarehouseExecutionError()
            self._entries[trace_id] = principal_id, handle

    def unregister(self, trace_id: str) -> None:
        with self._lock:
            del self._entries[trace_id]

    def cancel_query(self, trace_id: str) -> bool:
        with self._lock:
            entry = self._entries.get(trace_id)
        if entry is not None:
            entry[1].cancel()
        return entry is not None

    def cancel_all(self) -> None:
        with self._lock:
            handles = [handle for _, handle in self._entries.values()]
        for handle in handles:
            handle.cancel()


@dataclass
class _PrincipalSlots:
    permits: asyncio.BoundedSemaphore
    users: int = 0


class _Bulkhead:
    def __init__(self, config: ExecutionEngineConfig) -> None:
        self.config = config
        self.global_slots = asyncio.BoundedSemaphore(config.global_max_concurrency)
        self.principals: dict[str, _PrincipalSlots] = {}

    @asynccontextmanager
    async def acquire(self, principal_id: str) -> AsyncIterator[None]:
        slots = self.principals.get(principal_id)
        if slots is None:
            slots = _PrincipalSlots(
                asyncio.BoundedSemaphore(self.config.per_principal_max_concurrency)
            )
            self.principals[principal_id] = slots
        slots.users += 1
        personal = shared = False
        try:
            try:
                async with asyncio.timeout(self.config.queue_wait_timeout_seconds):
                    await slots.permits.acquire()
                    personal = True
                    await self.global_slots.acquire()
                    shared = True
            except TimeoutError:
                raise BackpressureRejectedError() from None
            yield
        finally:
            if shared:
                self.global_slots.release()
            if personal:
                slots.permits.release()
            slots.users -= 1
            if not slots.users:
                del self.principals[principal_id]


@dataclass(frozen=True)
class _Query:
    raw_sql: str
    context: PolicyCompilationContext
    decision: CompiledSqlDecision

    def physical_grants(
        self,
    ) -> dict[str, tuple[str, str, ClearanceLevel, tuple[ColumnMaskingRule, ...]]]:
        grants = {}
        for table in self.decision.referenced_tables:
            bindings = self.context.bindings_by_derived_table.get(
                table
            ) or self.context.bindings_by_derived_table.get(table.removeprefix("derived."), ())
            if len(bindings) != 1 or not bindings[0].masking_pushed_down:
                raise StaleAuthorizationEpochError()
            asset = self.context.assets_by_id[bindings[0].asset_id]
            grants[table] = (
                asset.asset_id,
                asset.domain_id,
                asset.classification,
                asset.schema_columns,
            )
        return grants


class GovernedSqlExecutionEngine:
    """One engine per event loop, using fresh owned UoWs on worker threads."""

    def __init__(
        self,
        uow_factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]],
        executor: WarehouseReadOnlyExecutor,
        cache: SqlCacheBackend | RedisSqlCache | None = None,
        config: ExecutionEngineConfig | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        self._executor = executor
        self._cache = cache if cache is not None else InMemorySqlCache()
        self.config = config or ExecutionEngineConfig()
        self.registry = InFlightQueryRegistry()
        self._bulkhead = _Bulkhead(self.config)
        self._flights: ScopedSingleFlight[tuple[WarehouseQueryResult, CacheStatus]] = (
            ScopedSingleFlight()
        )
        # Audit IDs are append-only. Serialize this short publication step within an
        # engine, so independent audit inserts cannot invalidate each other's memory UoW.
        self._audit_lock = asyncio.Lock()

    def _compile(
        self, raw_sql: str, principal: Principal, trace_id: str, domains: tuple[str, ...]
    ) -> _Query:
        ctx = read_policy_context(
            self._uow_factory,
            principal,
            trace_id,
            domains,
            self.config.max_limit,
            target=PolicyCompiler.single_table_target(raw_sql) if len(domains) == 1 else None,
        )
        return _Query(raw_sql, ctx, PolicyCompiler.compile(raw_sql, ctx))

    def _audit(self, query: _Query) -> None:
        audit = build_sql_decision_audit(
            query.decision, query.context, created_at=datetime.now(UTC)
        )
        atomic(self._uow_factory, lambda uow: uow.audit_traces.append(audit))

    async def _fence(self, query: _Query) -> None:
        ctx = query.context
        try:
            fresh = await _in_worker(
                self._compile, query.raw_sql, ctx.principal, ctx.trace_id, ctx.effective_domains
            )
        except (MissingDomainEpochError, EntityNotFoundError):
            raise StaleAuthorizationEpochError() from None
        if (
            fresh.context.domain_epochs != ctx.domain_epochs
            or fresh.decision.policy_digest != query.decision.policy_digest
            or fresh.decision.outcome != SqlDecisionOutcome.ALLOW
            or fresh.decision.referenced_tables != query.decision.referenced_tables
            or fresh.decision.compiled_sql != query.decision.compiled_sql
            or fresh.physical_grants() != query.physical_grants()
        ):
            raise StaleAuthorizationEpochError()

    async def _read(self, query: _Query) -> WarehouseQueryResult:
        handle = CancelHandle()
        try:
            async with self._bulkhead.acquire(query.context.principal.principal_id):
                worker = asyncio.create_task(
                    self._executor.execute(
                        decision=query.decision,
                        cancel_handle=handle,
                        max_payload_bytes=self.config.max_payload_bytes,
                    )
                )
                try:
                    async with asyncio.timeout(query.decision.enforced_timeout_ms / 1000):
                        result = await asyncio.shield(worker)
                    self._check_size(result, query)
                except BaseException:
                    # Interrupt the driver before waiting for its coroutine's cleanup.
                    # Only then can another query safely borrow this permit.
                    try:
                        handle.cancel()
                    finally:
                        worker.cancel()
                        await settle(worker)
                    raise
            await self._fence(query)  # Gate 2: result from the warehouse is still private.
            return result
        except TimeoutError:
            handle.cancel()
            raise WarehouseTimeoutError() from None
        except BaseException:
            handle.cancel()
            raise

    def _check_size(self, result: WarehouseQueryResult, query: _Query) -> None:
        if (
            query.decision.applied_limit is None
            or result.row_count > query.decision.applied_limit
            or len(result.model_dump_json().encode()) > self.config.max_payload_bytes
        ):
            raise WarehouseExecutionError()

    async def _allowed(self, query: _Query, bypass: bool) -> GovernedSqlOutcome:
        decision = query.decision
        assert decision.compiled_sql is not None
        key = build_scoped_sql_cache_key(query.context, decision.compiled_sql)

        async def miss() -> tuple[WarehouseQueryResult, CacheStatus]:
            if isinstance(self._cache, RedisSqlCache):
                value, hit = await self._cache.fill(
                    key, self.config.cache_ttl_seconds, lambda: self._read(query)
                )
                return value, "HIT" if hit else "MISS"
            # Close the interval between the first lookup and joining a flight.
            existing = await self._cache.get(key)
            if existing is not None:
                await self._fence(query)
                return existing, "HIT"
            value = await self._read(query)
            try:
                await self._cache.set(key, value, self.config.cache_ttl_seconds)
            except BaseException:
                await self._cache.delete(key)
                raise
            return value, "MISS"

        status: CacheStatus
        try:
            if bypass:
                result, status = await self._read(query), "BYPASSED"
            else:
                cached = await self._cache.get(key)
                if cached is not None:
                    result, status = cached, "HIT"
                else:
                    result, status = await self._flights.run(key, miss)
            self._check_size(result, query)
            # Gate 1 on a hit, Gate 3 for each individual leader/follower/bypass request.
            await self._fence(query)
        except StaleAuthorizationEpochError:
            if not bypass:
                await self._cache.delete(key)
            raise
        return GovernedSqlOutcome(
            decision=decision, status="OK", reason_code="OK", cache_status=status, result=result
        )

    async def execute(
        self,
        *,
        raw_sql: str,
        principal: Principal,
        trace_id: str,
        requested_domains: Sequence[str] | None = None,
        bypass_cache: bool = False,
    ) -> GovernedSqlOutcome:
        try:
            if isinstance(requested_domains, (str, bytes)):
                raise ValueError("Malformed domain scope")
            domains = principal.resolve_effective_domains(
                None if requested_domains is None else tuple(requested_domains)
            )
        except (AttributeError, ValueError):
            raise SqlAuthorizationDeniedError() from None
        try:
            query = await _in_worker(self._compile, raw_sql, principal, trace_id, domains)
            async with self._audit_lock:
                await _in_worker(self._audit, query)
        except (MissingDomainEpochError, PersistenceNotConfiguredError):
            raise
        except Exception:
            raise WarehouseExecutionError() from None
        decision = query.decision
        if decision.outcome != SqlDecisionOutcome.ALLOW:
            return GovernedSqlOutcome(
                decision=decision,
                status="DENIED",
                reason_code=decision.reason_code,
                cache_status="BYPASSED",
            )
        handle = CancelHandle()
        self.registry.register(trace_id, principal.principal_id, handle)
        operation = asyncio.create_task(self._allowed(query, bypass_cache))
        loop = asyncio.get_running_loop()

        def cancel_operation() -> None:
            loop.call_soon_threadsafe(operation.cancel)

        unregister = handle.register(cancel_operation)
        published = False
        try:
            try:
                outcome = await asyncio.shield(operation)
                handle.check()
                published = True
                return outcome
            except asyncio.CancelledError:
                if not handle.cancelled:
                    raise
                raise QueryCancelledError() from None
        except WarehouseExecutionError as exc:
            return GovernedSqlOutcome(
                decision=decision,
                status="DENIED"
                if isinstance(exc, (StaleAuthorizationEpochError, BackpressureRejectedError))
                else "ERROR",
                reason_code=exc.reason_code,
                cache_status="BYPASSED",
            )
        except Exception:
            return GovernedSqlOutcome(
                decision=decision,
                status="ERROR",
                reason_code=WarehouseExecutionError.reason_code,
                cache_status="BYPASSED",
            )
        finally:
            unregister()
            if not published:
                handle.cancel()
            if not operation.done():
                operation.cancel()
                await settle(operation)
            self.registry.unregister(trace_id)
