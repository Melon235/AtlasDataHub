"""Stage 3 public transports and generation fences over one governed warehouse."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import CompiledSqlDecision, SqlDecisionOutcome
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    SwapCode,
    staging_quality_seal,
)
from services.data_mcp.execution import (
    ExecutionEngineConfig,
    GovernedSqlExecutionEngine,
    GovernedSqlOutcome,
)
from services.data_mcp.executor import CancelHandle, WarehouseQueryResult
from services.data_mcp.server import create_data_mcp_app
from tests.unit.test_data_mcp_concurrency import Cache
from tests.unit.test_data_mcp_tools_e2e import AUTH, Rpc
from tests.unit.test_governance_api import failure, headers
from tests.unit.test_lineage_service import (
    HR,
    METRIC,
    RAW,
    RESTRICTED,
    SALES,
    SECRET,
    catalog,
    grant,
)
from tests.unit.test_repositories_uow import asset, audit, binding
from tests.unit.test_shadow_swap import LIVE, STAGE, WRITER, Harness, request

LINEAGE = "/api/v1/lineage/"
SWAP = "/api/v1/swaps/shadow"
TRACE = "trace_stage_03"


@contextmanager
def lineage_clients(*, cycle: bool = False, inactive_metric: bool = False) -> Iterator[Rpc]:
    store = InMemoryControlPlaneStore()

    def uow() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    data = catalog()
    with uow() as u:
        for d in data.domains:
            u.domains.create(d)
        for a in data.assets:
            u.data_assets.create(a)
        for b in data.bindings:
            if cycle and b.asset_id == HR:
                b = b.model_copy(update={"raw_source_ref": "derived.sales_comp"})
            u.asset_bindings.create(b)
        for m in data.metrics:
            u.semantic_metrics.create(m, audit=audit("metric"))
            if inactive_metric:
                u.semantic_metrics.create(
                    m.model_copy(
                        update={"metric_id": "retired", "metric_code": "old", "is_active": False}
                    ),
                    audit=audit("retired"),
                )
        for key, scope in [(HR, "hr"), (SALES, "sales")]:
            p = grant(key, scope=scope, cap=RESTRICTED).model_copy(update={"policy_id": key})
            u.rbac_policies.create(p, audit=audit(key))
        u.commit()

    with (
        TestClient(create_control_plane_app(AUTH, uow, lineage_redaction_secret=SECRET)) as http,
        TestClient(
            create_data_mcp_app(AUTH, uow_factory=uow, lineage_redaction_secret=SECRET),
            base_url="http://localhost:8101",
        ) as mcp,
    ):
        yield Rpc(http, mcp)


def assert_sanitized(body: str) -> None:
    for fragment in ("hr", "hr_payroll", "raw_restricted", "hr_emp", "retired"):
        assert fragment not in body


def test_lineage_transports_full_topology_redaction_and_impact() -> None:
    with lineage_clients() as rpc:
        for high in (False, True):
            domains = ["sales", "hr"] if high else ["sales"]
            user = rpc.issue_user(
                authorized_domains=domains, clearance="RESTRICTED" if high else "INTERNAL"
            )
            h = {"Authorization": "Bearer " + user, "X-Trace-Id": TRACE}
            token = rpc.token(TRACE, user=user)
            http = rpc.cp.get(LINEAGE + SALES, headers=h)
            mcp = rpc.post(
                "tools/call", token, {"name": "get_asset_lineage", "arguments": {"asset_id": SALES}}
            )
            impact = rpc.cp.get(LINEAGE + SALES + "/impact", headers=h)
            assert http.status_code == mcp.status_code == impact.status_code == 200
            envelope = mcp.json()["result"]["structuredContent"]
            graph = http.json()
            assert envelope == {
                "status": "OK",
                "reason_code": "OK",
                "trace_id": TRACE,
                "mcp_session_id": "mcp_" + TRACE,
                "lineage": graph,
            }
            assert impact.json()["impacted_metric_ids"] == [METRIC]
            assert impact.json()["redacted_downstream_count"] == 0
            assert {n["node_id"] for n in graph["nodes"]} == {
                k for e in graph["edges"] for k in (e["source_node_id"], e["target_node_id"])
            }
            if high:
                assert RAW in http.text and HR in mcp.text
                assert graph["redacted_node_count"] == 0
                assert {e["edge_type"] for e in graph["edges"]} == {
                    "MASKED_INTO",
                    "DERIVED_FROM",
                    "COMPUTES_METRIC",
                    "GOVERNED_BY_DOC",
                }
                narrowed = rpc.cp.get(
                    LINEAGE + SALES,
                    headers=h,
                    params={"requested_domains": "sales", "requested_max_clearance": "INTERNAL"},
                )
                assert narrowed.status_code == 200
                assert_sanitized(narrowed.text)
            else:
                assert graph["redacted_node_count"] == 2
                for response in (http, mcp, impact):
                    assert_sanitized(response.text)
                assert rpc.cp.get(LINEAGE + SALES, headers=h).json() == graph
                assert (
                    rpc.cp.get(
                        LINEAGE + SALES, headers=h | {"X-Trace-Id": "different_trace"}
                    ).json()
                    != graph
                )
                unknown = rpc.cp.get(LINEAGE + "absent", headers=h)
                hidden = rpc.cp.get(LINEAGE + HR, headers=h)
                assert (
                    unknown.status_code == hidden.status_code == 403
                    and unknown.content == hidden.content
                )
                denied = [rpc.call("get_asset_lineage", token, asset_id=k) for k in (HR, "absent")]
                assert denied[0] == denied[1] and denied[0]["reason_code"] == "AUTHORIZATION_DENIED"


def test_inactive_metric_preserves_topology_without_exposing_identity() -> None:
    with lineage_clients(inactive_metric=True) as rpc:
        impact = rpc.cp.get(
            LINEAGE + SALES + "/impact", headers={"Authorization": "Bearer " + rpc.user}
        )
        assert impact.status_code == 200 and impact.json()["impacted_metric_ids"] == [METRIC]
        assert impact.json()["redacted_downstream_count"] == 1
        assert_sanitized(impact.text)
        result = rpc.call(
            "get_asset_lineage", rpc.token(TRACE), asset_id=SALES, direction="DOWNSTREAM"
        )
        assert (
            result["lineage"]
            == rpc.cp.get(
                LINEAGE + SALES + "/impact",
                headers={"Authorization": "Bearer " + rpc.user, "X-Trace-Id": TRACE},
            ).json()["subgraph"]
        )


def test_lineage_admin_scope_epoch_and_input_validation() -> None:
    with lineage_clients() as rpc:
        user = rpc.issue_user(
            roles=["admin"], authorized_domains=["sales", "hr"], clearance="RESTRICTED"
        )
        h = {"Authorization": "Bearer " + user}
        assert RAW in rpc.cp.get(LINEAGE + SALES, headers=h).text
        token = rpc.token(TRACE, user=user)
        assert (
            rpc.call("get_asset_lineage", token, asset_id=SALES)["reason_code"]
            == "AUTHORIZATION_DENIED"
        )
        failure(
            rpc.cp.get(LINEAGE + SALES, headers=h | {"X-Trace-Id": "bad!"}), 400, "INVALID_SCOPE"
        )
        failure(
            rpc.cp.get(LINEAGE + SALES, headers=h, params={"max_depth": 0}), 400, "INVALID_SCOPE"
        )
        user = rpc.issue_user(authorized_domains=["missing", "sales"])
        failure(
            rpc.cp.get(LINEAGE + SALES, headers={"Authorization": "Bearer " + user}),
            503,
            "INFRASTRUCTURE_OR_EPOCH_FAILURE",
        )
        token = rpc.token(TRACE, user=user)
        assert (
            rpc.call("get_asset_lineage", token, asset_id=SALES)["reason_code"]
            == "INFRASTRUCTURE_OR_EPOCH_FAILURE"
        )
        limited = rpc.call(
            "get_asset_lineage",
            token,
            asset_id=SALES,
            requested_domains=["sales"],
            max_depth=1,
            direction="UPSTREAM",
        )
        assert limited["status"] == "OK" and limited["lineage"]["redacted_node_count"] == 1
        assert (
            rpc.call("get_asset_lineage", token, asset_id=SALES, requested_domains=[])[
                "reason_code"
            ]
            == "AUTHORIZATION_DENIED"
        )


def test_cycle_errors_are_generic_on_both_transports() -> None:
    with lineage_clients(cycle=True) as rpc:
        response = rpc.cp.get(LINEAGE + SALES, headers={"Authorization": "Bearer " + rpc.user})
        assert response.status_code == 409 and response.json() == {
            "status": "DENIED",
            "reason_code": "LINEAGE_CYCLE_DETECTED",
        }
        result = rpc.call("get_asset_lineage", rpc.token(TRACE), asset_id=SALES)
        assert result == {
            "trace_id": TRACE,
            "mcp_session_id": "mcp_" + TRACE,
            "status": "ERROR",
            "reason_code": "LINEAGE_CYCLE_DETECTED",
        }


def test_http_swaps_audit_replay_and_gate() -> None:
    h = Harness()
    payload = request().model_dump(mode="json")
    with TestClient(create_control_plane_app(AUTH, h.uow, shadow_swapper=h.w)) as c:
        worker = headers(c, "pipeline_worker", ("sales",)) | {"X-Trace-Id": TRACE}
        failure(
            c.post(SWAP, headers=headers(c, "analyst", ("sales",)), json=payload),
            403,
            "AUTHORIZATION_DENIED",
        )
        for replay in ("false", "true"):
            response = c.post(SWAP, headers=worker, json=payload)
            assert response.status_code == 200 and response.headers["X-Idempotent-Replay"] == replay
            assert response.json()["entity"]["new_domain_epoch"] == h.epoch() == 2
            assert h.swaps == 1
        failure(
            c.post(SWAP, headers=worker, json=payload | {"raw_source_ref": "other"}),
            409,
            "IDEMPOTENCY_CONFLICT",
        )
        for trace, code, body in (
            (
                "blocked_mask",
                "MASKING_NOT_VERIFIED",
                payload
                | {"quality_snapshot": payload["quality_snapshot"] | {"masking_verified": False}},
            ),
            (
                "blocked_name",
                "INVALID_SHADOW_TABLE_NAME",
                payload | {"target_derived_table": "raw_restricted.secret"},
            ),
        ):
            response = c.post(SWAP, headers=worker | {"X-Trace-Id": trace}, json=body)
            failure(response, 422, code)
            assert "secret" not in response.text
        records = c.get("/api/v1/audit", headers=worker).json()
        assert {
            (r["trace_id"], r["status_code"])
            for r in records
            if r["action"] == "shadow_table_swap_blocked"
        } == {
            ("blocked_name", "INVALID_SHADOW_TABLE_NAME"),
            ("blocked_mask", "MASKING_NOT_VERIFIED"),
        }
        assert h.swaps == 1 and h.epoch() == 2 and h.w.read_live_table(LIVE)[1] == ((2,),) * 12


def test_http_writer_requires_separate_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness()
    monkeypatch.delenv("WAREHOUSE_WRITER_POSTGRES_DSN", raising=False)
    monkeypatch.setenv("WAREHOUSE_RO_POSTGRES_DSN", "dbname=warehouse user=warehouse_ro")
    with (
        TestClient(create_control_plane_app(AUTH, h.uow)) as c,
        patch("services.control_plane.main.psycopg.connect") as connect,
    ):
        failure(
            c.post(
                SWAP,
                headers=headers(c, "pipeline_worker", ("sales",)),
                json=request().model_dump(mode="json"),
            ),
            503,
            "PERSISTENCE_UNCONFIGURED",
        )
        connect.assert_not_called()


@pytest.mark.parametrize(
    ("code", "status"),
    [
        ("STAGING_TABLE_MISSING", 409),
        ("SWAP_LOCK_TIMEOUT", 409),
        ("SWAP_EXECUTION_FAILED", 503),
        ("COMPENSATION_REQUIRED", 503),
    ],
)
def test_http_swap_error_mapping(code: SwapCode, status: int) -> None:
    h = Harness()
    with (
        TestClient(create_control_plane_app(AUTH, h.uow, shadow_swapper=h.w)) as c,
        patch.object(h.w, "atomic_swap", side_effect=ShadowSwapError(code)),
    ):
        failure(
            c.post(
                SWAP,
                headers=headers(c, "data_steward", ("sales",)),
                json=request().model_dump(mode="json"),
            ),
            status,
            code,
        )


class LiveTableReader:
    """Test warehouse port reads the physical table named by the real compiler decision."""

    def __init__(self, h: Harness) -> None:
        self.tables = h.w
        self.barrier: asyncio.Barrier | None = None
        self.release = asyncio.Event()
        self.calls = 0

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        assert (
            decision.outcome == SqlDecisionOutcome.ALLOW
            and decision.compiled_sql
            and decision.applied_limit
        )
        assert decision.referenced_tables == (LIVE,)
        self.calls += 1
        columns, rows = self.tables.read_live_table(decision.referenced_tables[0])
        if self.barrier is not None:
            await self.barrier.wait()
            await self.release.wait()
        cancel_handle.check()
        return WarehouseQueryResult(columns=columns, rows=rows, row_count=len(rows), elapsed_ms=1)


def batch(version: int) -> tuple[tuple[int], ...]:
    return tuple((100 * version + i,) for i in range(12))


class System:
    def __init__(self) -> None:
        self.h = Harness()
        with self.h.uow() as u:
            u.asset_bindings.create(
                binding().model_copy(update={"binding_id": "binding", "masking_pushed_down": True})
            )
            u.commit()
        # Restore the initial grant as part of the epoch-1 fixture. A governance
        # write to install it at runtime would correctly advance the initial epoch.
        self.h.store._published.policies["p"] = grant("orders", subject="pipeline")
        self.h.w.put_live_table(LIVE, ("count",), batch(1))
        self.db = LiveTableReader(self.h)
        self.cache = Cache()
        self.engine = GovernedSqlExecutionEngine(
            self.h.uow,
            self.db,
            self.cache,
            ExecutionEngineConfig(
                global_max_concurrency=24,
                per_principal_max_concurrency=24,
                queue_wait_timeout_seconds=5,
            ),
        )
        self.seq = 0

    async def read(self, limit: int = 12) -> GovernedSqlOutcome:
        self.seq += 1
        return await self.engine.execute(
            raw_sql=f"SELECT count FROM derived.orders LIMIT {limit}",
            principal=WRITER,
            trace_id=f"read_{self.seq:08}",
        )

    def publish(self, version: int, reject: str = "") -> None:
        rows = batch(version)
        req = request(version)
        if reject:
            self.h.w.put_staging_table(
                STAGE, ("count",), [] if reject == "empty" else [("unmasked",)] * 12
            )
            change = {"row_count": 0} if reject == "empty" else {"masking_verified": False}
            payload = req.model_dump()
            payload["quality_snapshot"].update(change)
            with pytest.raises(
                QualityGateFailedError,
                match="^"
                + ("EMPTY_STAGING_TABLE" if reject == "empty" else "MASKING_NOT_VERIFIED")
                + "$",
            ):
                self.h.service.execute_swap(WRITER, payload, f"blocked_{reject}")
        else:
            self.h.w.put_staging_table(
                STAGE, ("count",), rows, quality_seal=staging_quality_seal(asset(), req)
            )
            result = self.h.service.execute_swap(WRITER, req, f"publish_{version}")
            assert result.entity.new_domain_epoch == version

    def clean(self) -> None:
        assert self.engine.registry.active_count == self.engine._flights.active_count == 0
        assert (
            self.engine._bulkhead.global_slots._value == 24 and not self.engine._bulkhead.principals
        )


def generation(response: GovernedSqlOutcome, version: int) -> None:
    assert response.status == "OK" and response.result
    assert response.result.columns == ("count",) and response.result.row_count == 12
    assert response.result.rows == batch(version)


async def test_swap_invalidates_cached_generation_immediately() -> None:
    s = System()
    assert s.h.epoch() == 1
    for expected in ("MISS", "HIT"):
        result = await s.read()
        generation(result, 1)
        assert result.cache_status == expected
    await asyncio.to_thread(s.publish, 2)
    result = await s.read()
    generation(result, 2)
    assert result.cache_status == "MISS" and s.db.calls == s.cache.writes == 2
    s.clean()


async def test_inflight_crossing_swap_cannot_publish_or_populate_cache() -> None:
    s = System()
    barrier = s.db.barrier = asyncio.Barrier(2)
    async with asyncio.timeout(10):
        task = asyncio.create_task(s.read())
        await barrier.wait()
        try:
            await asyncio.to_thread(s.publish, 2)
        finally:
            s.db.release.set()
        stale = await task
    assert (stale.status, stale.reason_code, stale.result) == (
        "DENIED",
        "STALE_AUTHORIZATION_EPOCH",
        None,
    )
    assert s.cache.writes == 0
    s.db.barrier = None
    fresh = await s.read()
    generation(fresh, 2)
    assert fresh.cache_status == "MISS"
    s.clean()


async def test_24_concurrent_readers_across_two_swaps_and_two_gate_failures() -> None:
    s = System()
    async with asyncio.timeout(60):
        current = 1
        for wave, (candidate, reject) in enumerate(((2, "mask"), (2, ""), (3, "empty"), (3, ""))):
            # Warm the common key. Each reader also uses a cold, distinct key
            # so all 24 physical reads, rather than one flight, straddle the write.
            generation(await s.read(), current)
            assert (await s.read()).cache_status == "HIT"
            barrier = s.db.barrier = asyncio.Barrier(25)
            s.db.release.clear()
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(s.read(64 + 24 * wave + i)) for i in range(24)]
                await barrier.wait()
                try:
                    slots = s.engine._bulkhead.principals[WRITER.principal_id].permits
                    assert s.engine.registry.active_count == 24
                    assert slots.locked() and s.engine._bulkhead.global_slots.locked()
                    writes = s.cache.writes
                    await asyncio.to_thread(s.publish, candidate, reject)
                finally:
                    s.db.release.set()
            s.db.barrier = None
            if reject:
                for task in tasks:
                    generation(task.result(), current)
                assert s.cache.writes == writes + 24
            else:
                for task in tasks:
                    stale = task.result()
                    assert (stale.status, stale.reason_code, stale.result) == (
                        "DENIED",
                        "STALE_AUTHORIZATION_EPOCH",
                        None,
                    )
                assert s.cache.writes == writes
                current = candidate
            assert s.h.epoch() == current and s.h.w.list_live_tables() == (LIVE,)
            assert slots._value == 24
            s.clean()
            # Every request here begins strictly after the writer returns.
            after = await s.read()
            generation(after, current)
            assert after.cache_status == ("HIT" if reject else "MISS")
            for outcome in await asyncio.gather(*(s.read() for _ in range(24))):
                generation(outcome, current)
                assert outcome.cache_status == "HIT"
            s.clean()
    assert current == 3 and s.h.swaps == 2


def test_mcp_sql_tool_observes_http_swap_on_shared_store() -> None:
    s = System()
    with (
        TestClient(create_control_plane_app(AUTH, s.h.uow, shadow_swapper=s.h.w)) as cp,
        TestClient(
            create_data_mcp_app(
                AUTH, uow_factory=s.h.uow, warehouse_executor=s.db, sql_cache=s.cache
            ),
            base_url="http://localhost:8101",
        ) as mcp,
    ):
        rpc = Rpc(cp, mcp)
        user = rpc.issue_user(principal_id="pipeline", roles=["pipeline_worker"])
        for i, (v, expected) in enumerate(((1, "MISS"), (1, "HIT"), (2, "MISS"), (2, "HIT"))):
            if i == 2:
                s.h.w.put_staging_table(
                    STAGE,
                    ("count",),
                    batch(2),
                    quality_seal=staging_quality_seal(asset(), request()),
                )
                out = cp.post(
                    SWAP,
                    headers={"Authorization": "Bearer " + user},
                    json=request().model_dump(mode="json"),
                )
                assert out.status_code == 200 and out.json()["entity"]["new_domain_epoch"] == 2
            response = rpc.call(
                "execute_governed_sql",
                rpc.token(f"transport_{i}", user=user),
                sql="SELECT count FROM derived.orders LIMIT 12",
            )
            assert response["status"] == "OK" and response["cache_status"] == expected
            assert response["result"]["rows"] == [list(row) for row in batch(v)]
        assert s.db.calls == 2 and s.h.swaps == 1


def test_reused_jwt_signing_key_fails_closed_on_both_transports() -> None:
    reused = AUTH.signing_secret.encode()
    with (
        TestClient(create_control_plane_app(AUTH, lineage_redaction_secret=reused)) as cp,
        TestClient(
            create_data_mcp_app(AUTH, lineage_redaction_secret=reused),
            base_url="http://localhost:8101",
        ) as mcp,
    ):
        failure(cp.get(LINEAGE + SALES), 503, "AUTH_MISCONFIGURED")
        failure(mcp.post("/mcp", json={}), 503, "AUTH_MISCONFIGURED")
