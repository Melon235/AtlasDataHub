"""Publication visibility, document governance and scoped catalog regressions."""

import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from services.assistant.planner import route_intent
from services.assistant.service import _QueryTools
from services.assistant.state import AssistantQueryRequest
from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.memory import InMemoryControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import ClearanceLevel
from services.control_plane.services.conflict_detector import evaluate_metric_evidence
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.governance_service import (
    ControlPlaneGovernanceService,
    read_lineage_catalog,
)
from services.control_plane.services.knowledge_sync_service import (
    KnowledgeDocumentIngestRequest,
    KnowledgeSyncService,
)
from services.control_plane.services.lineage_service import LineageGraphService
from services.control_plane.services.shadow_swap_service import ShadowSwapService
from services.knowledge_sync.bridge import LocalSharedKnowledgeWriter, stage13_document_id
from services.workbench.accounts import ACCOUNTS
from services.workbench.knowledge_corpus import PUBLICATIONS
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5c_data.test_catalog import principal
from tests.unit.test_conflict_and_fanout import item
from tests.unit.test_repositories_uow import metric


@pytest.fixture
def rt(tmp_path: Path) -> Iterator[WorkbenchRuntime]:
    parent = tmp_path / "ledger space %?#"
    parent.mkdir()
    runtime = WorkbenchRuntime(parent / "knowledge", hash_salt="local-integrity-test")
    try:
        yield runtime
    finally:
        runtime.warehouse.close()


@pytest.mark.parametrize("fail_commit", (False, True))
def test_read_during_build_commit_and_compensation(
    rt: WorkbenchRuntime, monkeypatch: pytest.MonkeyPatch, fail_commit: bool
) -> None:
    warehouse = rt.warehouse
    sql = "SELECT SUM(amount) FROM derived.sales_orders_masked WHERE region='east'"
    building, finish_build = Event(), Event()
    before_commit, release_commit, after_commit, acknowledge = (Event() for _ in range(4))
    request = rt.prepare_staging_batch("sales", verified=True).swap_request
    original_list = warehouse.list_live_tables

    def pause_build() -> tuple[str, ...]:
        building.set()
        assert finish_build.wait(8)
        return original_list()

    class PausedCommit(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            before_commit.set()
            assert release_commit.wait(8)
            if fail_commit:
                raise PersistenceError("commit unavailable")
            super().commit()
            after_commit.set()
            assert acknowledge.wait(8)

    monkeypatch.setattr(warehouse, "list_live_tables", pause_build)
    service = ShadowSwapService(lambda: PausedCommit(rt.store), warehouse)

    def read() -> tuple[int, int]:
        with warehouse._connection() as db:
            assert db.execute("PRAGMA query_only").fetchone() == (1,)
            return db.execute(sql).fetchone()[0], db.execute(
                "SELECT count(*) FROM derived.sqlite_schema WHERE type='table'"
            ).fetchone()[0]

    directory = warehouse.directory
    with warehouse._connection() as old, ThreadPoolExecutor(max_workers=3) as pool:
        change = pool.submit(
            service.execute_swap, principal("admin.gov"), request, "sales_commit_visibility"
        )
        try:
            assert building.wait(5)
            assert pool.submit(read).result(timeout=2) == (200, 88)
            finish_build.set()
            assert before_commit.wait(5)
            assert pool.submit(read).result(timeout=2) == (200, 88)
            assert all(p.stat().st_mode & 0o777 == 0o600 for p in directory.iterdir())
            release_commit.set()
            if fail_commit:
                with pytest.raises(PersistenceError):
                    change.result(timeout=5)
                assert read() == (200, 88) and warehouse.generation == 1
                assert len(list(directory.iterdir())) == 1
            else:
                assert after_commit.wait(5)
                assert pool.submit(read).result(timeout=2) == (320, 88)
                acknowledge.set()
                assert change.result(timeout=5).entity.new_domain_epoch == 2
        finally:
            finish_build.set()
            release_commit.set()
            acknowledge.set()
        warehouse.close()
        assert old.execute(sql).fetchone() == (200,)
        with pytest.raises(sqlite3.OperationalError):
            old.execute("DELETE FROM derived.sales_orders_masked")
    assert not directory.exists()


@pytest.mark.parametrize(
    ("text", "severity"),
    [
        ("| 规则项 | 现行规定 |\n| 公式 | =SUM(amount - refund_amount) → 180 |", "CRITICAL"),
        ("| Property | Value |\n| Unit | USD |", "HIGH"),
        ("| 指标编码 | 公式 |\n| other_metric | AVG(amount) |\n| {code} | SUM(amount) |", "LOW"),
        ("历史口径为 `SUM(amount)`，现行口径改为 `SUM(amount-refund_amount)`。", "CRITICAL"),
        ("示例：\n```sql\nSUM(amount)\n```\n公式：SUM(amount-refund_amount)", "CRITICAL"),
        ("示例：\n以昨日批次核算。\n正式规定：扣除退款。", "HIGH"),
        ("历史口径为 AVG(amount)，当前执行公式：SUM(amount)。", "LOW"),
        ("| 指标编码 | 历史口径 | 现行公式 |\n| {code} | AVG(amount) | SUM(amount) |", "LOW"),
    ],
)
def test_governing_table_and_current_clause(text: str, severity: str) -> None:
    m = metric().model_copy(update={"sql_expression": "SUM(amount)", "unit": "CNY"})
    alert = evaluate_metric_evidence(
        m, item(text.format(code=m.metric_code)), trace_id="audit_rules"
    )
    assert alert and alert.conflict_severity == severity


async def test_routing_keeps_unauthorized_metadata_out_of_plan(rt: WorkbenchRuntime) -> None:
    p = principal("alice.east")
    table = "derived.sales_orders_masked"
    with rt.uow() as u:
        grant = u.rbac_policies.get_by_id("sales_orders_masked_sales-east")
    admin = principal("admin.gov")
    writer = ControlPlaneGovernanceService(rt.uow)
    writer.upsert_policy(
        admin, grant.model_copy(update={"denied_columns": (*grant.denied_columns, "amount")})
    )
    req = AssistantQueryRequest(question="指标口径", metric_code="east_region_revenue")
    port = _QueryTools(Mock(), Mock(), rt.uow, p, req, "catalog_projection")
    entries = port.routing_catalog()
    assert all(e.table != table for e in entries)
    with pytest.raises(AuthorizationDeniedError):
        route_intent(p, req, entries)
    for question in ("核查 finance 的指标", "内审与采购订单"):
        with pytest.raises(AuthorizationDeniedError):
            route_intent(p, AssistantQueryRequest(question=question), entries)
    writer.upsert_policy(admin, grant.model_copy(update={"is_active": False}))
    for name in (table, "derived.fraud_alerts", "raw_restricted.sales_orders_raw"):
        req = AssistantQueryRequest(question="核查口径", sql_override="SELECT amount FROM " + name)
        port = _QueryTools(Mock(), Mock(), rt.uow, p, req, "override_projection")
        plan = await port.prepare(route_intent(p, req, port.routing_catalog()))
        assert plan.asset_id is None and port.target_table is None
        assert plan.sql == req.sql_override  # The compiler still makes the audited SQL decision.


@pytest.mark.parametrize(
    ("name", "domain"),
    [
        ("alice.east", "sales"),
        ("bob.finance", "finance"),
        ("carol.hr", "hr"),
    ],
)
def test_registered_raw_lineage_stays_opaque(rt: WorkbenchRuntime, name: str, domain: str) -> None:
    p = principal(name)
    with read_lineage_catalog(rt.uow, p, p.authorized_domains, require_policies=True) as (
        snapshot,
        policies,
    ):
        sub = LineageGraphService().query_subgraph(
            snapshot,
            p,
            rt.pipelines[domain].asset.asset_id,
            "raw_lineage_audit",
            max_depth=5,
            policies=policies,
        )
    raw = [n for n in sub.nodes if n.node_type == "RAW_SOURCE"]
    assert raw and all(
        n.is_redacted
        and n.node_id.startswith("redacted_")
        and n.qualified_name is None
        and n.domain_id == "redacted"
        and not n.metadata
        for n in raw
    )
    body = sub.model_dump_json()
    assert "raw_restricted" not in body
    assert all(
        pipeline.raw.split(".")[1] not in {n.node_id for n in sub.nodes}
        for pipeline in rt.pipelines.values()
    )


def test_five_domain_stage_authorization(
    rt: WorkbenchRuntime, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WORKBENCH_PASSWORD_ALICE_EAST", "local-east-reader")
    name = "scoped.operator"
    monkeypatch.setitem(
        ACCOUNTS,
        name,
        (
            "受限发布员",
            ("sales", "finance", "hr", "supply_chain"),
            ClearanceLevel.CONFIDENTIAL,
            ("pipeline_worker",),
        ),
    )
    monkeypatch.setenv("WORKBENCH_PASSWORD_SCOPED_OPERATOR", "local-operator")
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret="local-test-key-" * 4),
        rt.uow,
        workbench_enabled=True,
        workbench_stager=rt,
    )
    with TestClient(app, base_url="http://127.0.0.1:8100", client=("127.0.0.1", 4310)) as client:
        for user, password in (("alice.east", "local-east-reader"), (name, "local-operator")):
            login = client.post("/api/auth/login", json={"username": user, "password": password})
            assert login.status_code == 200
            headers = {"Authorization": "Bearer " + login.json()["access_token"]}
            for domain in rt.pipelines:
                response = client.post(
                    "/api/workbench/pipelines/stage",
                    headers=headers,
                    json={"domain_id": domain, "verified": True},
                )
                assert response.status_code == 403
                assert response.json()["reason_code"] == "AUTHORIZATION_DENIED"


def test_served_document_write_checks_acl_and_parser_budget(rt: WorkbenchRuntime) -> None:
    doc = next(x for x in PUBLICATIONS if "sales-west" in x.acl)
    root = rt.warehouse.directory.parent / "knowledge"
    path = root / doc.path
    original = path.read_bytes()
    sync = Mock()
    service = KnowledgeSyncService(rt.uow, LocalSharedKnowledgeWriter(root), sync)
    request = KnowledgeDocumentIngestRequest(
        domain_id="sales",
        asset_id="regional_policy",
        binding_id="regional_policy_binding",
        document_id=stage13_document_id(doc.path),
        relative_file_name=path.name,
        document_version="v2",
        classification=doc.classification,
        content_text="修订口径",
        trigger_sync=False,
    )
    east = principal("alice.east").model_copy(
        update={"roles": ("sales-east", "pipeline_worker"), "clearance": doc.classification}
    )
    with pytest.raises(AuthorizationDeniedError):
        service.ingest_document(east, request, "regional_deny")
    with pytest.raises(ScopeValidationError):
        service.ingest_document(
            principal("admin.gov"),
            request.model_copy(update={"content_text": "a" * (8 * 1024 * 1024 + 1)}),
            "served_size",
        )
    assert path.read_bytes() == original
    sync.run_sync.assert_not_called()
    with rt.uow() as u:
        assert u.domains.get_domain_epochs(("sales",)) == {"sales": 1}
