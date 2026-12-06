"""Stage 3 authorization, materialization and publication invariants."""

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import LineageNode, LineageNodeType
from services.control_plane.services.shadow_swap_service import (
    QualityGateFailedError,
    ShadowSwapError,
    evaluate_shadow_swap_quality_gate,
    staging_quality_seal,
)
from services.data_mcp.catalog import verify_publications
from services.data_mcp.execution import GovernedSqlExecutionEngine
from services.data_mcp.executor import PostgresWarehouseReadOnlyExecutor
from services.warehouse.shadow_swap import PostgresWarehouseShadowSwapper
from tests.unit.test_data_mcp_concurrency import Driver
from tests.unit.test_governance_api import AUTH, headers
from tests.unit.test_lineage_service import (
    HR,
    METRIC,
    RAW,
    RESTRICTED,
    SALES,
    SVC,
    TRACE,
    catalog,
    edge,
    grant,
    user,
)
from tests.unit.test_repositories_uow import FakeConnection, asset
from tests.unit.test_shadow_swap import LIVE, STAGE, WRITER, FakeWriter, Harness, request
from tests.unit.test_stage3_e2e_concurrent import System


@pytest.mark.parametrize("invalid", ["foreign", "unmasked", "ambiguous_case", "quoted_target"])
def test_metric_requires_authoritative_target_grant(invalid: str) -> None:
    data = catalog()
    metric = data.metrics[0]
    bindings = list(data.bindings)
    if invalid == "foreign":
        metric = metric.model_copy(update={"domain_id": "hr"})
    elif invalid == "quoted_target":
        metric = metric.model_copy(update={"target_derived_table": 'derived."SALES_COMP"'})
    else:
        bindings[1] = bindings[1].model_copy(
            update={
                "masking_pushed_down": invalid != "unmasked",
                "derived_warehouse_table": "derived.sales_comp"
                if invalid == "unmasked"
                else '"Derived"."Sales_Comp"',
            }
        )
    data = data.model_copy(update={"metrics": (metric,), "bindings": bindings})
    report = SVC.analyze_impact(
        data, user("sales", "hr", level=RESTRICTED), SALES, TRACE, policies=(grant(SALES),)
    )
    assert report.impacted_metric_ids == ()
    assert METRIC not in report.model_dump_json()
    assert report.redacted_downstream_count == (
        0 if invalid in {"ambiguous_case", "quoted_target"} else 1
    )


@pytest.mark.parametrize("kind", [LineageNodeType.PIPELINE_JOB, LineageNodeType.COLUMN])
def test_supplemental_metadata_requires_an_authoritative_grant(kind: LineageNodeType) -> None:
    private = LineageNode(
        node_id="detail",
        node_type=kind,
        domain_id="sales",
        display_name="private_detail",
        metadata={"definition": "restricted_metadata"},
    )
    data = catalog().model_copy(
        update={
            "extra_nodes": (private,),
            "extra_edges": (edge(SALES, "detail", "private_detail"),),
        }
    )
    graph = SVC.query_subgraph(data, user("sales"), SALES, TRACE, policies=(grant(SALES),))
    assert (
        "private_detail" not in graph.model_dump_json()
        and "restricted_metadata" not in graph.model_dump_json()
    )
    assert any(n.is_redacted and n.node_type == kind for n in graph.nodes)


def test_shared_references_preserve_owner_domains_and_max_classification() -> None:
    data = catalog()
    hr, sales = data.bindings
    data = data.model_copy(
        update={
            "assets": (asset(HR, "hr", level=RESTRICTED), asset(SALES)),
            "bindings": (
                hr.model_copy(update={"knowledge_document_id": "shared_record"}),
                sales.model_copy(
                    update={"raw_source_ref": RAW.upper(), "knowledge_document_id": "shared_record"}
                ),
            ),
        }
    )
    limited = SVC.query_subgraph(data, user("sales", level=RESTRICTED), SALES, TRACE)
    text = limited.model_dump_json().lower()
    assert "shared_record" not in text and RAW not in text
    full = SVC.query_subgraph(data, user("sales", "hr", level=RESTRICTED), SALES, TRACE)
    assert RAW in full.model_dump_json().lower()
    assert (
        next(n.classification for n in full.nodes if n.display_name == "shared_record")
        == RESTRICTED
    )


@pytest.mark.parametrize("source", ["different_asset", "different_snapshot", "missing", "empty"])
def test_locked_materialization_must_match_producer_evidence(source: str) -> None:
    h = Harness()
    r = request()
    proof = staging_quality_seal(asset(), r)
    if source == "different_asset":
        proof = staging_quality_seal(asset("other", "hr"), r)
    elif source == "different_snapshot":
        proof = staging_quality_seal(asset(), request(3))
    h.w.put_staging_table(
        STAGE,
        ("count",),
        [] if source == "empty" else [(1,)] * 12,
        quality_seal=None if source == "missing" else proof,
    )
    reason = "EMPTY_STAGING_TABLE" if source == "empty" else "MASKING_NOT_VERIFIED"
    with pytest.raises(QualityGateFailedError, match="^" + reason + "$"):
        h.service.execute_swap(WRITER, r, TRACE)
    assert h.w.read_live_table(LIVE)[1] == ((1,),) and h.epoch() == 1
    with h.uow() as u:
        audit = u.audit_traces.get_by_trace_id(TRACE)
        assert (audit.action, audit.status_code) == ("shadow_table_swap_blocked", reason)
        assert not u.asset_quality_snapshots.list_for_asset("orders")


def test_zero_threshold_cannot_publish_empty_snapshot() -> None:
    r = request()
    r = r.model_copy(
        update={
            "thresholds": r.thresholds.model_copy(update={"min_row_count": 0}),
            "quality_snapshot": r.quality_snapshot.model_copy(update={"row_count": 0}),
        }
    )
    with pytest.raises(QualityGateFailedError, match="^EMPTY_STAGING_TABLE$"):
        evaluate_shadow_swap_quality_gate(asset(), r)


@pytest.mark.parametrize("state", ["uncommitted", "other_token", "other_table", "committed"])
async def test_only_committed_generation_can_be_cached(state: str) -> None:
    system = System()
    token = "f" * 32
    if state != "uncommitted":
        req = request()
        if state == "other_table":
            req = req.model_copy(
                update={"target_derived_table": "derived.other", "binding_id": "other"}
            )
            system.h.w.put_staging_table(
                STAGE, ("count",), [(2,)] * 12, quality_seal=staging_quality_seal(asset(), req)
            )
        result = system.h.service.execute_swap(WRITER, req, TRACE)
        if state != "other_token":
            token = result.entity.swap_token
    # The driver supplies the generation marker and rows from a single pinned relation.
    driver = Driver(((2,),))
    driver.table_comment = f"atlasdh:live:{TRACE}:{token}"

    def validate(items: tuple[tuple[str, str, str], ...]) -> None:
        assert items == ((LIVE, TRACE, token),)
        verify_publications(system.h.uow, items)

    engine = GovernedSqlExecutionEngine(
        system.h.uow,
        PostgresWarehouseReadOnlyExecutor(lambda: driver, verify_publications=validate),
        system.cache,
    )
    result_read = await engine.execute(
        principal=WRITER, raw_sql="SELECT count FROM derived.orders", trace_id="release_check"
    )
    assert driver.closed == 1 and any(
        q.startswith('LOCK TABLE "derived"."orders"') for q in driver.commands
    )
    if state == "committed":
        assert (
            result_read.status == "OK" and result_read.result and result_read.result.rows == ((2,),)
        )
        assert system.cache.writes == 1
    else:
        assert (result_read.reason_code, result_read.result) == ("STALE_AUTHORIZATION_EPOCH", None)
        assert system.cache.writes == driver.fetches == 0
    assert engine.registry.active_count == 0


def test_wrong_control_database_closed_before_starting_any_uow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class OtherDb(FakeConnection):
        dbname = "restored_catalog"
        closed = False

        def close(self) -> None:
            self.closed = True

    conn = OtherDb()
    monkeypatch.setenv("CONTROL_PLANE_POSTGRES_DSN", "dbname=local_fixture")
    with (
        TestClient(create_control_plane_app(AUTH)) as app,
        patch("services.control_plane.main.psycopg.connect", return_value=conn),
    ):
        result = app.get("/api/v1/domains", headers=headers(app))
    assert result.status_code == 503 and result.json()["reason_code"] == "PERSISTENCE_FAILURE"
    assert conn.closed and not conn.calls


@pytest.mark.parametrize("case", ["valid", "seal", "empty", "inherited", "owner_acl"])
def test_pg_checks_locked_batch_before_ddl_and_preserves_seal_for_undo(case: str) -> None:
    seal = staging_quality_seal(asset(), request())
    token = "a" * 32
    comments: dict[int, str] = {2: "wrong" if case == "seal" else seal}
    tables = {LIVE: 1, STAGE: 2}

    class Writer(FakeWriter):
        def execute(
            self, query: sql.SQL | sql.Composed, params: Sequence[object] | None = None, /
        ) -> None:
            super().execute(query, params)
            q = query.as_string()
            if q.startswith("SELECT pg_catalog.obj_description"):
                assert params == (2,)
                if "pg_class c" in q:
                    assert "c.relowner = current_user::regrole" in q and "aclexplode(a.attacl)" in q
                    assert any(
                        "LOCK TABLE ONLY" in cmd and '"batch"' in cmd for cmd, _ in self.commands
                    )
                self.row = None if case == "owner_acl" else (comments[2],)
            elif q.startswith("COMMENT ON TABLE"):
                comments[2] = q.split(" IS '")[1][:-1]
            elif q.startswith("SELECT EXISTS"):
                self.row = (case != "empty",)
            elif (
                q.startswith("SELECT c.oid")
                and case == "inherited"
                and params == ("staging_derived", "batch")
            ):
                assert "pg_catalog.pg_inherits" in q
                self.row = (2, "r", True)

    conn = Writer(tables)
    adapter = PostgresWarehouseShadowSwapper(lambda: conn)
    if case != "valid":
        with pytest.raises((QualityGateFailedError, ShadowSwapError)):
            adapter.atomic_swap(
                staging_table=STAGE, target_derived_table=LIVE, swap_token=token, quality_seal=seal
            )
        assert not any(cmd.startswith("ALTER TABLE") for cmd, _ in conn.commands)
        assert tables == {LIVE: 1, STAGE: 2} and conn.closed
        return
    with adapter.serialized(
        staging_table=STAGE, target_derived_table=LIVE, trace_id=TRACE
    ) as lease:
        receipt = lease.atomic_swap(
            staging_table=STAGE, target_derived_table=LIVE, swap_token=token, quality_seal=seal
        )
        assert comments[2] == f"atlasdh:live:{TRACE}:{token}"
        lease.rollback_swap(receipt)
    assert tables == {LIVE: 1, STAGE: 2} and comments[2] == seal


def test_pending_memory_read_settles_after_compensation(monkeypatch: pytest.MonkeyPatch) -> None:
    h = Harness()
    swapped, reading, release = Event(), Event(), Event()

    def pending() -> None:
        with pytest.raises(ShadowSwapError, match="^SWAP_LOCK_TIMEOUT$"):
            h.w.read_live_table(LIVE)
        swapped.set()
        assert release.wait(5)

    h.w.on_after_swap = pending

    def reader() -> tuple[tuple[str, ...], tuple[tuple[Any, ...], ...]]:
        reading.set()
        return h.w.read_live_table(LIVE)

    from services.control_plane.repositories.errors import PersistenceError
    from services.control_plane.repositories.memory import InMemoryControlPlaneUnitOfWork

    def fail(_: InMemoryControlPlaneUnitOfWork) -> None:
        raise PersistenceError()

    monkeypatch.setattr(InMemoryControlPlaneUnitOfWork, "commit", fail)
    with ThreadPoolExecutor(2) as pool:
        writer = pool.submit(h.service.execute_swap, WRITER, request(), TRACE)
        assert swapped.wait(5)
        result = pool.submit(reader)
        try:
            assert reading.wait(5)
        finally:
            release.set()
        with pytest.raises(PersistenceError):
            writer.result(timeout=5)
        assert result.result(timeout=5)[1] == ((1,),)
    assert h.epoch() == 1


def test_unclassified_summary_cannot_disclose_restricted_columns_under_rbac() -> None:
    data = catalog().model_copy(update={"extra_edges": (edge(HR, SALES, "private_column_rule"),)})
    result = SVC.query_subgraph(
        data,
        user("hr", "sales", level=RESTRICTED),
        SALES,
        TRACE,
        policies=(grant(SALES), grant(HR, scope="hr")),
    )
    assert {HR, SALES} <= {n.node_id for n in result.nodes}
    assert "private_column_rule" not in result.model_dump_json()
    limited = SVC.query_subgraph(data, user("hr", "sales"), SALES, TRACE)
    assert "private_column_rule" not in limited.model_dump_json()
