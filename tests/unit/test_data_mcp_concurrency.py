"""Real UoW/compiler, controlled scheduling, and a synchronous fake warehouse driver."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Event
from typing import Any

import psycopg
import pytest
from psycopg import sql
from psycopg.pq import TransactionStatus

from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import ClearanceLevel, CompiledSqlDecision, Principal
from services.data_mcp.cache import InMemorySqlCache, build_scoped_sql_cache_key
from services.data_mcp.execution import (
    ExecutionEngineConfig,
    GovernedSqlExecutionEngine,
    GovernedSqlOutcome,
)
from services.data_mcp.executor import (
    CancelHandle,
    PostgresWarehouseReadOnlyExecutor,
    QueryCancelledError,
    WarehouseExecutionError,
    WarehouseQueryResult,
    WarehouseTimeoutError,
)
from services.data_mcp.policy_compiler import PolicyCompiler
from tests.unit.test_policy_compiler import snapshot
from tests.unit.test_repositories_uow import audit, domain

QUERY = "SELECT id FROM orders"


class Cache(InMemorySqlCache):
    def __init__(self) -> None:
        super().__init__()
        self.reads = self.writes = self.evictions = 0
        self.read_target = 0
        self.joined = asyncio.Event()
        self.on_hit: Callable[[], None] | None = None
        self.on_write: Callable[[], None] | None = None

    async def get(self, key: str) -> WarehouseQueryResult | None:
        self.reads += 1
        if self.reads == self.read_target:
            self.joined.set()
        hit = await super().get(key)
        if hit and self.on_hit:
            self.on_hit()
        return hit

    async def set(self, key: str, value: WarehouseQueryResult, ttl_seconds: float) -> None:
        self.writes += 1
        await super().set(key, value, ttl_seconds)
        if self.on_write:
            self.on_write()

    async def delete(self, key: str) -> None:
        self.evictions += 1
        await super().delete(key)


class Warehouse:
    def __init__(self) -> None:
        self.handles: dict[str, CancelHandle] = {}
        self.barrier: asyncio.Barrier | None = None
        self.release = asyncio.Event()
        self.release.set()
        self.error: WarehouseExecutionError | None = None

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        assert decision.compiled_sql and decision.trace_id not in self.handles
        self.handles[decision.trace_id] = cancel_handle
        if self.barrier:
            await self.barrier.wait()
        await self.release.wait()
        if self.error:
            raise self.error
        return WarehouseQueryResult(
            columns=("owner",), rows=((decision.principal_id,),), row_count=1, elapsed_ms=1
        )


class Harness:
    def __init__(self, config: ExecutionEngineConfig | None = None) -> None:
        self.store = InMemoryControlPlaneStore()
        self.cache = Cache()
        self.db = Warehouse()
        self.engine = GovernedSqlExecutionEngine(self.uow, self.db, self.cache, config)
        ctx = snapshot()
        self.principal = ctx.principal
        with self.uow() as u:
            for d in ("sales", "hr"):
                u.domains.create(domain(d))
            for a in ctx.assets_by_id.values():
                u.data_assets.create(a)
            for bindings in ctx.bindings_by_derived_table.values():
                u.asset_bindings.create(bindings[0])
            for policy in ctx.policies:
                u.rbac_policies.create(policy, audit=audit(policy.policy_id))
            u.commit()

    def uow(self) -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(self.store)

    def run(
        self,
        i: int,
        *,
        principal: Principal | None = None,
        query: str = QUERY,
        bypass: bool = False,
    ) -> asyncio.Task[GovernedSqlOutcome]:
        return asyncio.create_task(
            self.engine.execute(
                raw_sql=query,
                principal=principal or self.principal,
                trace_id=f"sql_{i:05}",
                bypass_cache=bypass,
            )
        )

    def revoke(self, kind: str) -> None:
        with self.uow() as u:
            if kind == "epoch":
                u.domains.bump_domain_epoch("sales")
            elif kind == "policy":
                p = u.rbac_policies.get_by_id("orders")
                u.rbac_policies.upsert(
                    p.model_copy(update={"is_active": False}), audit=audit("revoked")
                )
            else:
                a = u.data_assets.get_by_id("orders")
                u.data_assets.upsert(
                    a.model_copy(update={"classification": ClearanceLevel.RESTRICTED}),
                    audit=audit("classified"),
                )
            u.commit()

    def clean(self) -> None:
        assert self.engine.registry.active_count == self.engine._flights.active_count == 0
        assert not self.engine._bulkhead.principals
        assert (
            self.engine._bulkhead.global_slots._value == self.engine.config.global_max_concurrency
        )


@pytest.mark.parametrize("change", ["epoch", "policy", "classification"])
async def test_twenty_inflight_reads_revoked_before_cache(change: str) -> None:
    h = Harness(ExecutionEngineConfig(global_max_concurrency=20, per_principal_max_concurrency=20))
    barrier = h.db.barrier = asyncio.Barrier(21)
    h.db.release.clear()
    tasks = [h.run(i, query=f"{QUERY} WHERE id={i}") for i in range(20)]
    async with asyncio.timeout(15):
        await barrier.wait()
        assert h.engine.registry.active_count == len(h.db.handles) == 20
        h.revoke(change)
        h.db.release.set()
        results = await asyncio.gather(*tasks)
    assert all(
        (r.status, r.reason_code, r.result) == ("DENIED", "STALE_AUTHORIZATION_EPOCH", None)
        for r in results
    )
    assert h.cache.writes == 0
    h.clean()


async def test_fifty_cold_requests_one_read_and_each_audited() -> None:
    h = Harness()
    h.cache.read_target = 51  # 50 initial lookups plus the leader's double check
    h.db.release.clear()
    start = asyncio.Barrier(50)

    async def query(i: int) -> GovernedSqlOutcome:
        await start.wait()
        return await h.run(i)

    tasks = [asyncio.create_task(query(i)) for i in range(50)]
    async with asyncio.timeout(20):
        await h.cache.joined.wait()
        assert len(h.db.handles) == 1 and h.engine.registry.active_count == 50
        h.db.release.set()
        results = await asyncio.gather(*tasks)
    assert all(
        r.cache_status == "MISS" and r.result and r.result.rows == (("alice",),) for r in results
    )
    assert len({r.decision.trace_id for r in results}) == 50
    assert (await h.run(51)).cache_status == "HIT"
    assert h.cache.writes == len(h.db.handles) == 1
    with h.uow() as u:
        records = u.audit_traces.list_recent(principal_id="alice", limit=100)
        assert len(records) == 51 and all(r.sql_decision_outcome == "ALLOW" for r in records)
    h.clean()


async def test_twenty_principals_roles_and_row_policies_do_not_share() -> None:
    h = Harness(ExecutionEngineConfig(global_max_concurrency=20))
    principals = []
    with h.uow() as u:
        template = u.rbac_policies.get_by_id("orders")
        for i in range(20):
            role = f"reader{i}"
            principals.append(
                h.principal.model_copy(update={"principal_id": f"user{i}", "roles": (role,)})
            )
            u.rbac_policies.create(
                template.model_copy(
                    update={
                        "policy_id": role,
                        "principal_match": f"role:{role}",
                        "row_filter_sql": f"id = {i}",
                    }
                ),
                audit=audit(role),
            )
        u.commit()
    h.db.barrier = asyncio.Barrier(20)
    async with asyncio.timeout(20):
        results = await asyncio.gather(*(h.run(i, principal=p) for i, p in enumerate(principals)))
    assert (
        len(h.db.handles)
        == h.cache.writes
        == len({r.decision.policy_digest for r in results})
        == 20
    )
    for i, r in enumerate(results):
        assert r.result and r.result.rows == ((f"user{i}",),)
        assert r.decision.compiled_sql and f"id = {i}" in r.decision.compiled_sql
    h.clean()


@pytest.mark.parametrize("cancel_first", [False, True])
async def test_one_waiter_cancels_shared_worker_survives(cancel_first: bool) -> None:
    h = Harness()
    h.db.release.clear()
    h.cache.read_target = 4
    tasks = [h.run(i) for i in range(3)]
    async with asyncio.timeout(10):
        await h.cache.joined.wait()
        first = int(next(iter(h.db.handles)).split("_")[1])
        victim = first if cancel_first else (first + 1) % 3
        tasks[victim].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[victim]
        assert not any(handle.cancelled for handle in h.db.handles.values())
        h.db.release.set()
        survivors = await asyncio.gather(*(task for i, task in enumerate(tasks) if i != victim))
    assert len(h.db.handles) == 1 and all(r.status == "OK" for r in survivors)
    h.clean()


async def test_registry_cancel_all_waiters_then_retry() -> None:
    h = Harness()
    h.db.release.clear()
    h.cache.read_target = 5
    tasks = [h.run(i) for i in range(4)]
    async with asyncio.timeout(10):
        await h.cache.joined.wait()
        assert h.engine.registry.cancel_query("sql_00001")
        h.engine.registry.cancel_all()
        outcomes = await asyncio.gather(*tasks)
    assert all(r.reason_code == "QUERY_CANCELLED" and r.result is None for r in outcomes)
    assert len(h.db.handles) == 1 and all(handle.cancelled for handle in h.db.handles.values())
    assert h.cache.writes == 0
    h.clean()
    h.db.release.set()
    assert (await h.run(10)).status == "OK"


@pytest.mark.parametrize("phase", ["hit", "publish", "bypass"])
async def test_last_publication_gate(phase: str) -> None:
    h = Harness()
    if phase == "hit":
        assert (await h.run(0)).status == "OK"
        h.cache.on_hit = lambda: h.revoke("epoch")
        results = [await h.run(1)]
        assert h.cache.evictions == 1 and h.cache.writes == 1
    elif phase == "publish":
        h.db.release.clear()
        h.cache.read_target = 9
        tasks = [h.run(i) for i in range(8)]
        async with asyncio.timeout(10):
            await h.cache.joined.wait()
            # Gate 2 passed. All eight callers must independently recheck after the write.
            h.cache.on_write = lambda: h.revoke("policy")
            h.db.release.set()
            results = list(await asyncio.gather(*tasks))
        assert h.cache.writes == 1 and h.cache.evictions == 8
    else:
        barrier = h.db.barrier = asyncio.Barrier(2)
        h.db.release.clear()
        task = h.run(0, bypass=True)
        async with asyncio.timeout(10):
            await barrier.wait()
            h.revoke("epoch")
            h.db.release.set()
            results = [await task]
        assert h.cache.reads == h.cache.writes == h.cache.evictions == 0
    assert all(r.reason_code == "STALE_AUTHORIZATION_EPOCH" and not r.result for r in results)
    assert len(h.db.handles) == 1
    h.clean()


async def test_bulkheads_reject_one_principal_and_admit_another() -> None:
    h = Harness(
        ExecutionEngineConfig(
            global_max_concurrency=4,
            per_principal_max_concurrency=2,
            queue_wait_timeout_seconds=0.05,
        )
    )
    barrier = h.db.barrier = asyncio.Barrier(3)
    h.db.release.clear()
    a = [h.run(i, bypass=True) for i in range(2)]
    async with asyncio.timeout(10):
        await barrier.wait()
        reject = h.run(2, bypass=True)
        b = [
            h.run(i, principal=h.principal.model_copy(update={"principal_id": "bob"}), bypass=True)
            for i in (3, 4)
        ]
        await barrier.wait()
        r = await reject
        assert r.reason_code == "BACKPRESSURE_REJECTED" and not r.result
        assert len(h.db.handles) == 4
        h.db.release.set()
        assert all(r.cache_status == "BYPASSED" and r.result for r in await asyncio.gather(*a, *b))
    h.clean()


async def test_seeded_hundred_task_cancellation_settles_every_lease() -> None:
    h = Harness(
        ExecutionEngineConfig(global_max_concurrency=100, per_principal_max_concurrency=100)
    )
    barrier = h.db.barrier = asyncio.Barrier(101)
    h.db.release.clear()
    tasks = [h.run(i, bypass=True) for i in range(100)]
    victims = set(random.Random(20261206).sample(range(100), 50))
    async with asyncio.timeout(20):
        await barrier.wait()
        for i in victims:
            tasks[i].cancel()
        cancelled = await asyncio.gather(*(tasks[i] for i in victims), return_exceptions=True)
        assert all(isinstance(v, asyncio.CancelledError) for v in cancelled)
        h.db.release.set()
        good = await asyncio.gather(*(t for i, t in enumerate(tasks) if i not in victims))
    assert len(good) == 50 and all(r.status == "OK" for r in good)
    assert {i for i in range(100) if h.db.handles[f"sql_{i:05}"].cancelled} == victims
    assert h.cache.writes == h.cache.reads == 0
    h.clean()


async def test_rejections_and_failed_audit_have_no_side_effects_on_data_plane() -> None:
    h = Harness()
    for i, query in enumerate(["SELECT 1", "SELECT typo FROM orders"]):
        r = await h.run(i, query=query)
        assert r.status == "DENIED" and not r.result and r.cache_status == "BYPASSED"
        with h.uow() as u:
            audit = u.audit_traces.get_by_trace_id(r.decision.trace_id)
            assert (
                audit.retry_class == r.decision.retry_class
                and audit.sql_decision_outcome == r.decision.outcome
            )
    with pytest.raises(WarehouseExecutionError):  # duplicate trace, audit cannot commit
        await h.run(0)
    assert not h.db.handles and h.cache.reads == h.cache.writes == 0


async def test_failed_leader_not_cached_or_left_in_flight() -> None:
    h = Harness()
    h.db.error = WarehouseTimeoutError()
    h.db.release.clear()
    h.cache.read_target = 5
    tasks = [h.run(i) for i in range(4)]
    async with asyncio.timeout(10):
        await h.cache.joined.wait()
        h.db.release.set()
        outcomes = await asyncio.gather(*tasks)
    assert all(r.reason_code == "WAREHOUSE_TIMEOUT" and not r.result for r in outcomes)
    assert len(h.db.handles) == 1 and h.cache.writes == 0
    h.clean()
    h.db.error = None
    assert (await h.run(5)).status == "OK"


async def test_key_dimensions_ttl_lru_and_immutable_cache_values() -> None:
    ctx = snapshot()
    principal = ctx.principal
    keys = {
        build_scoped_sql_cache_key(ctx.model_copy(update=update), "SQL")
        for update in (
            {},
            {"principal": principal.model_copy(update={"roles": ("analyst", "admin")})},
            {"principal": principal.model_copy(update={"tenant_id": "tenant2"})},
            {"principal": principal.model_copy(update={"principal_id": "bob"})},
            {"principal": principal.model_copy(update={"authorized_domains": ("sales", "hr")})},
            {"policies": ()},
            {"domain_epochs": {"sales": 10}},
        )
    }
    assert len(keys) == 7 and build_scoped_sql_cache_key(ctx, "SQL2") not in keys
    assert all(
        k.startswith("atlasdh:sql:")
        and len(k.split(":")) == 7
        and all(len(d) == 64 for d in k.split(":")[2:])
        for k in keys
    )
    now = 0.0
    cache = InMemorySqlCache(capacity=2, clock=lambda: now)
    value = WarehouseQueryResult(
        columns=("v",), rows=(({"items": [1]},),), row_count=1, elapsed_ms=1
    )
    await cache.set("a", value, 2)
    await cache.set("b", value, 3)
    assert await cache.get("a") == value
    await cache.set("c", value, 4)
    assert await cache.get("b") is None
    with pytest.raises(TypeError):
        value.rows[0][0]["items"] = ()
    now = 2
    assert await cache.get("a") is None and await cache.get("c") == value


@dataclass
class Info:
    transaction_status: TransactionStatus = TransactionStatus.IDLE


@dataclass
class Column:
    name: str = "value"


class DriverCursor:
    def __init__(self, conn: Driver, name: str) -> None:
        self.conn = conn
        self.name = name

    @property
    def description(self) -> tuple[Column, ...]:
        return (Column(),)

    def execute(self, query: sql.Composable, /) -> None:
        self.conn.commands.append(query.as_string(None))
        if self.name:
            self.conn.started.set()
            if self.conn.block:
                assert self.conn.interrupted.wait(4)
                raise psycopg.errors.QueryCanceled("cancel request")
            if self.conn.failure:
                raise self.conn.failure

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self.name:
            if "obj_description" in self.conn.commands[-1]:
                return (self.conn.table_comment,)
            return self.conn.identity
        self.conn.fetches += 1
        return next(self.conn.rows, None)


class Driver:
    def __init__(self, rows: tuple[tuple[Any, ...], ...] = ()) -> None:
        self.info = Info()
        self.autocommit = False
        self.table_comment: str | None = None
        self.identity = ("warehouse_ro", "warehouse_ro", "warehouse")
        self.rows = iter(rows)
        self.started = Event()
        self.interrupted = Event()
        self.block = False
        self.closed = self.fetches = self.cancels = 0
        self.failure: Exception | None = None
        self.commands: list[str] = []
        self.names: list[str] = []

    @contextmanager
    def cursor(self, name: str, /) -> Iterator[DriverCursor]:
        self.names.append(name)
        yield DriverCursor(self, name)

    def cancel_safe(self, *, timeout: float) -> None:
        assert 0 < timeout <= 1.0
        assert not self.closed
        self.cancels += 1
        self.interrupted.set()

    def close(self) -> None:
        self.closed += 1


async def test_pg_read_only_session_stream_row_limit_and_payload_budget() -> None:
    decision = PolicyCompiler.compile(QUERY, snapshot(max_limit=2))
    conn = Driver((("目录",), ("汉" * 90000,), ("unused",)))
    result = await PostgresWarehouseReadOnlyExecutor(lambda: conn).execute(
        decision=decision, cancel_handle=CancelHandle()
    )
    assert result.columns == ("value",) and result.rows == (("目录",),) and result.row_count == 1
    assert result.truncated_by_bytes and len(result.model_dump_json().encode()) <= 262144
    assert conn.fetches == 2 and conn.names == ["", "atlasdh_read"] and conn.closed == 1
    assert conn.commands[:2] == ["SET TRANSACTION READ ONLY", "SET LOCAL statement_timeout = 5000"]
    assert conn.commands[-1] == decision.compiled_sql
    conn = Driver((("one",), ("two",), ("three",)))
    result = await PostgresWarehouseReadOnlyExecutor(lambda: conn).execute(
        decision=decision, cancel_handle=CancelHandle()
    )
    assert (
        result.rows == (("one",), ("two",)) and not result.truncated_by_bytes and conn.fetches == 2
    )
    with pytest.raises(WarehouseExecutionError):
        await PostgresWarehouseReadOnlyExecutor(Driver).execute(
            decision=decision, max_payload_bytes=1, cancel_handle=CancelHandle()
        )


async def test_pg_non_allow_rejected_before_connect_and_identity_checked() -> None:
    def forbidden() -> Driver:
        pytest.fail("Rejected SQL opened a warehouse connection")

    for query in ("SELECT 1", "SELECT typo FROM orders"):
        decision = PolicyCompiler.compile(query, snapshot())
        with pytest.raises(WarehouseExecutionError):
            await PostgresWarehouseReadOnlyExecutor(forbidden).execute(
                decision=decision, cancel_handle=CancelHandle()
            )
    decision = PolicyCompiler.compile(QUERY, snapshot())
    for identity in (
        ("admin", "admin", "warehouse"),
        ("warehouse_ro", "warehouse_ro", "control_plane"),
    ):
        conn = Driver()
        conn.identity = identity

        def connect(c: Driver = conn) -> Driver:
            return c

        with pytest.raises(WarehouseExecutionError):
            await PostgresWarehouseReadOnlyExecutor(connect).execute(
                decision=decision, cancel_handle=CancelHandle()
            )
        assert conn.closed == 1 and not conn.started.is_set()


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (
            psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
            WarehouseTimeoutError,
        ),
        (
            psycopg.errors.QueryCanceled("canceling statement due to user request"),
            QueryCancelledError,
        ),
        (psycopg.OperationalError("private driver details"), WarehouseExecutionError),
    ],
)
async def test_driver_errors_are_typed_and_redacted(
    failure: Exception, expected: type[WarehouseExecutionError]
) -> None:
    conn = Driver()
    conn.failure = failure
    with pytest.raises(expected) as ex:
        await PostgresWarehouseReadOnlyExecutor(lambda: conn).execute(
            decision=PolicyCompiler.compile(QUERY, snapshot()), cancel_handle=CancelHandle()
        )
    assert str(ex.value) == expected.reason_code and conn.closed == 1
    assert conn.cancels == int(expected is WarehouseTimeoutError)


@pytest.mark.parametrize("mode", ["handle", "task", "timeout"])
async def test_driver_cancellation_interrupts_and_joins_worker(mode: str) -> None:
    conn = Driver()
    conn.block = True
    handle = CancelHandle()
    decision = PolicyCompiler.compile(
        QUERY, snapshot(enforced_timeout_ms=200 if mode == "timeout" else 5000)
    )
    task = asyncio.create_task(
        PostgresWarehouseReadOnlyExecutor(lambda: conn).execute(
            decision=decision, cancel_handle=handle
        )
    )
    assert await asyncio.to_thread(conn.started.wait, 2)
    if mode == "handle":
        handle.cancel()
        handle.cancel()
    elif mode == "task":
        task.cancel()
    expected = {
        "handle": QueryCancelledError,
        "task": asyncio.CancelledError,
        "timeout": WarehouseTimeoutError,
    }[mode]
    with pytest.raises(expected):
        await task
    assert handle.cancelled and conn.cancels == conn.closed == 1
    late = Event()
    handle.register(late.set)
    assert late.is_set()


async def test_epoch_independent_policy_and_physical_grants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Simulate a metadata source that failed to advance its epoch. An authorized
    # principal remains entitled to the table after reclassification in this case.
    h = Harness()
    with h.uow() as u:
        original_epochs = u.domains.get_domain_epochs(("sales",))
        monkeypatch.setattr(
            type(u.domains), "get_domain_epochs", lambda self, domains: original_epochs
        )
        p = u.rbac_policies.get_by_id("orders")
        u.rbac_policies.upsert(
            p.model_copy(update={"max_clearance": ClearanceLevel.RESTRICTED}),
            audit=audit("clearance"),
        )
        u.commit()
    principal = h.principal.model_copy(update={"clearance": ClearanceLevel.RESTRICTED})
    for index, change in enumerate(("classification", "policy")):
        barrier = h.db.barrier = asyncio.Barrier(2)
        h.db.release.clear()
        task = h.run(index, principal=principal)
        async with asyncio.timeout(8):
            await barrier.wait()
            h.revoke(change)
            h.db.release.set()
            r = await task
        assert r.reason_code == "STALE_AUTHORIZATION_EPOCH" and r.result is None
    assert h.cache.writes == 0


async def test_foreign_binding_ambiguity_and_scope_refused() -> None:
    h = Harness()
    with h.uow() as u:
        binding = u.asset_bindings.get_by_id("staff")
        u.asset_bindings.upsert(
            binding.model_copy(update={"derived_warehouse_table": "derived.orders"}),
            audit=audit("ambiguous"),
        )
        u.commit()
    r = await h.run(0)
    assert r.decision.outcome == "TERMINAL_BLOCK" and not r.result
    with pytest.raises(WarehouseExecutionError, match="AUTHORIZATION_DENIED"):
        await h.engine.execute(
            raw_sql=QUERY, principal=h.principal, trace_id="denied_001", requested_domains=("hr",)
        )
    assert not h.db.handles and h.cache.reads == h.cache.writes == 0


async def test_failed_audit_commit_blocks_warehouse(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness()

    def fail(_: InMemoryControlPlaneUnitOfWork) -> None:
        raise RuntimeError("private persistence detail")

    monkeypatch.setattr(InMemoryControlPlaneUnitOfWork, "commit", fail)
    with pytest.raises(WarehouseExecutionError, match="^WAREHOUSE_EXECUTION_FAILURE$"):
        await h.run(0)
    assert h.cache.reads == h.cache.writes == 0 and not h.db.handles
    h.clean()


def test_adapter_read_only_snapshot_and_batched_binding_lookup() -> None:
    from services.control_plane.repositories.errors import PersistenceError
    from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
    from tests.unit.test_repositories_uow import FakeConnection

    h = Harness()
    with h.uow() as u:
        original = u.domains.get_domain_epochs(("sales",))
        u.set_read_only()
        u.domains.bump_domain_epoch("sales")
        with pytest.raises(PersistenceError):
            u.commit()
    with h.uow() as u:
        assert u.domains.get_domain_epochs(("sales",)) == original
    conn = FakeConnection()
    conn.results.append([])
    with PostgresControlPlaneUnitOfWork(conn) as uow:
        uow.set_read_only()
        assert not uow.asset_bindings.find_by_derived_tables(("Derived.Orders", "ORDERS"))
    assert conn.calls[0][0].endswith("SERIALIZABLE")
    assert conn.calls[1] == ("SET TRANSACTION READ ONLY", ())
    assert "translate(derived_warehouse_table," in conn.calls[2][0]
    assert "Derived.Orders" not in conn.calls[2][0]
    assert "ANY(%s)" in conn.calls[2][0] and conn.calls[2][1] == (["derived.orders", "orders"],)
    assert conn.rollbacks == 1 and conn.commits == 0


async def test_queued_cancellation_returns_personal_permit_and_global_backpressure() -> None:
    h = Harness(
        ExecutionEngineConfig(
            global_max_concurrency=1,
            per_principal_max_concurrency=2,
            queue_wait_timeout_seconds=0.08,
        )
    )
    barrier = h.db.barrier = asyncio.Barrier(2)
    h.db.release.clear()
    first = h.run(0, bypass=True)
    async with asyncio.timeout(8):
        await barrier.wait()
        bob = h.principal.model_copy(update={"principal_id": "bob"})
        queued = h.run(1, principal=bob, bypass=True)
        while "bob" not in h.engine._bulkhead.principals:
            await asyncio.sleep(0)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued
        assert "bob" not in h.engine._bulkhead.principals
        blocked = await h.run(2, principal=bob, bypass=True)
        assert blocked.reason_code == "BACKPRESSURE_REJECTED"
        h.db.release.set()
        assert (await first).status == "OK"
    assert len(h.db.handles) == 1
    h.clean()


async def test_worker_settles_before_releasing_permits_or_registry() -> None:
    h = Harness()
    started = asyncio.Event()
    interrupted = asyncio.Event()
    cleaning = asyncio.Event()
    closed = asyncio.Event()

    class SlowClose:
        async def execute(
            self,
            *,
            decision: CompiledSqlDecision,
            max_payload_bytes: int,
            cancel_handle: CancelHandle,
        ) -> WarehouseQueryResult:
            cancel_handle.register(interrupted.set)
            started.set()
            try:
                await asyncio.Future[None]()
            finally:
                await interrupted.wait()
                cleaning.set()
                await closed.wait()
            raise AssertionError("unexpected completion")

    engine = GovernedSqlExecutionEngine(
        h.uow, SlowClose(), config=ExecutionEngineConfig(global_max_concurrency=1)
    )
    request = asyncio.create_task(
        engine.execute(
            raw_sql=QUERY, principal=h.principal, trace_id="slow_close", bypass_cache=True
        )
    )
    async with asyncio.timeout(8):
        await started.wait()
        request.cancel()
        await cleaning.wait()
        request.cancel()  # a second cancellation cannot skip driver settlement
        assert not request.done() and engine.registry.active_count == 1
        assert engine._bulkhead.global_slots.locked()
        closed.set()
        with pytest.raises(asyncio.CancelledError):
            await request
    assert not engine._bulkhead.global_slots.locked() and not engine._bulkhead.principals
    assert engine.registry.active_count == 0


def test_cancel_closes_local_read_path_even_if_remote_cancel_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from socket import SHUT_RDWR
    from unittest.mock import MagicMock

    conn = MagicMock(spec=psycopg.Connection)
    stream = MagicMock()
    duplicate = MagicMock()
    duplicate.__enter__.return_value = stream
    monkeypatch.setattr("services.data_mcp.executor.socket.fromfd", lambda *_: duplicate)
    conn.cancel_safe.side_effect = psycopg.errors.CancellationTimeout()
    executor = PostgresWarehouseReadOnlyExecutor(lambda: conn)
    handle = CancelHandle()
    with executor._connection(handle):
        handle.cancel()
    conn.cancel_safe.assert_called_once_with(timeout=1.0)
    conn.cancel.assert_not_called()
    stream.shutdown.assert_called_once_with(SHUT_RDWR)
    duplicate.__exit__.assert_called_once()
    conn.close.assert_called_once()


async def test_legacy_unbounded_pg_cancel_fails_closed_before_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = Driver()
    monkeypatch.setattr(type(psycopg.capabilities), "has_cancel_safe", lambda self: False)
    with pytest.raises(WarehouseExecutionError):
        await PostgresWarehouseReadOnlyExecutor(lambda: conn).execute(
            decision=PolicyCompiler.compile(QUERY, snapshot()), cancel_handle=CancelHandle()
        )
    assert not conn.commands and conn.closed == 1


async def test_inflight_foreign_binding_collision_with_stable_local_epoch() -> None:
    h = Harness()
    gate = h.db.barrier = asyncio.Barrier(2)
    h.db.release.clear()
    with h.uow() as u:
        expected = u.domains.get_domain_epochs(("sales",))
    task = h.run(0)
    async with asyncio.timeout(8):
        await gate.wait()
        try:
            with h.uow() as u:
                foreign = u.asset_bindings.get_by_id("staff")
                u.asset_bindings.upsert(
                    foreign.model_copy(update={"derived_warehouse_table": "ORDERS"}),
                    audit=audit("foreign_binding"),
                )
                u.commit()
            with h.uow() as u:
                assert u.domains.get_domain_epochs(("sales",)) == expected
        finally:
            h.db.release.set()
        result = await task
    assert (result.reason_code, result.result) == ("STALE_AUTHORIZATION_EPOCH", None)
    assert h.cache.writes == 0
    h.clean()
