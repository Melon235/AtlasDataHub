"""Registered catalog, immutable generations, authorized routing and reproducible publications."""

import json
import re
import sqlite3
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock

import pytest

from services.assistant.planner import route_intent
from services.assistant.service import _QueryTools
from services.assistant.state import AssistantQueryRequest
from services.control_plane.schemas.contracts import ClearanceLevel, Principal
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.governance_service import read_lineage_catalog
from services.control_plane.services.lineage_service import _build
from services.control_plane.services.shadow_swap_service import ShadowSwapService
from services.workbench.accounts import ACCOUNTS
from services.workbench.enterprise_catalog import RELATIONS
from services.workbench.knowledge_corpus import PUBLICATIONS, materialize_corpus
from services.workbench.runtime import WorkbenchRuntime


@pytest.fixture
def runtime(tmp_path: Path) -> Iterator[WorkbenchRuntime]:
    runtime = WorkbenchRuntime(tmp_path / "knowledge", hash_salt="fixture-local-salt")
    try:
        yield runtime
    finally:
        runtime.warehouse.close()


def principal(account: str) -> Principal:
    _, domains, clearance, roles = ACCOUNTS[account]
    return Principal(
        principal_id=account,
        subject=account,
        authorized_domains=domains,
        clearance=clearance,
        roles=roles,
    )


def test_catalog_and_lineage(runtime: WorkbenchRuntime) -> None:
    admin = principal("admin.gov")
    domains = admin.authorized_domains
    with read_lineage_catalog(runtime.uow, admin, domains, require_policies=False) as (snap, _):
        assert Counter(a.domain_id for a in snap.assets) == dict(
            sales=60, finance=60, hr=48, supply_chain=48, risk_compliance=48
        )
        assets = {a.asset_id: a for a in snap.assets}
        assert Counter(
            b.derived_warehouse_table.split(".")[0]
            for b in snap.bindings
            if b.derived_warehouse_table
        ) == dict(raw_restricted=88, staging_derived=88, derived=88)
        assert len(set(b.asset_id for b in snap.bindings if b.derived_warehouse_table)) == 264
        assert Counter(m.domain_id for m in snap.metrics) == dict.fromkeys(domains, 9)
        topology = _build(snap, assets, set(assets), set(domains), admin.clearance, None)
        assert len(topology.edges) >= 300
        for domain in ("sales", "hr", "supply_chain"):
            source = runtime.pipelines[domain]
            for start, end in zip(
                (source.raw, source.staging, source.live, "finance_revenue_ledger_masked"),
                (source.staging, source.live, "finance_revenue_ledger_masked", "fraud_alerts"),
                strict=True,
            ):
                assert topology.dag.has_edge(start.split(".")[-1], end.split(".")[-1])
    with runtime.uow() as u:
        assert u.domains.get_domain_epochs(domains) == dict.fromkeys(domains, 1)
        grants = u.rbac_policies.list_by_domains(domains)
        assert len(grants) >= 40
        assert all(
            g.row_filter_sql and g.denied_columns
            for g in grants
            if g.principal_match in {"sales-east", "sales-west"}
        )
    assert all(
        runtime.prepare_staging_batch(d, verified=True).report.masking_verified for d in domains
    )
    print(f"catalog edges={len(topology.edges)} grants={len(grants)}")


def test_catalog_scoped_planner(runtime: WorkbenchRuntime) -> None:
    req = AssistantQueryRequest(question="口径核算")
    for name in ACCOUNTS:
        actor = principal(name)
        summaries = _QueryTools(
            Mock(), Mock(), runtime.uow, actor, req, "route_catalog"
        ).routing_catalog()
        assert len(summaries) == 9 * len(actor.authorized_domains)
        for e in summaries:
            for question in (e.title + "的计算依据是什么？", e.code.replace("_", " ")):
                plan = route_intent(actor, AssistantQueryRequest(question=question), summaries)
                assert (
                    plan.domains,
                    plan.metric_code,
                    plan.asset_id,
                    plan.governing_document_id,
                ) == ((e.domain,), e.code, e.asset_id, e.document_id)
            explicit = route_intent(
                actor,
                AssistantQueryRequest(
                    question="查指标", metric_domain_id=e.domain, metric_code=e.code
                ),
                summaries,
            )
            assert explicit.metric_code == e.code
        if name != "admin.gov":
            with pytest.raises(AuthorizationDeniedError):
                route_intent(
                    actor, AssistantQueryRequest(question="核查供应链内审的权限复核项"), summaries
                )
    narrowed = principal("admin.gov").model_copy(update={"clearance": ClearanceLevel.INTERNAL})
    entries = _QueryTools(
        Mock(), Mock(), runtime.uow, narrowed, req, "narrow_catalog"
    ).routing_catalog()
    assert {e.domain for e in entries} == {"sales", "supply_chain"}


def test_pinned_generations_and_cleanup(runtime: WorkbenchRuntime) -> None:
    warehouse = runtime.warehouse
    directory = warehouse.directory
    assert directory.stat().st_mode & 0o777 == 0o700
    sql = "SELECT SUM(amount) FROM derived.sales_orders_masked WHERE region='east'"

    def total() -> int:
        with warehouse._connection() as conn:
            return int(conn.execute(sql).fetchone()[0])

    assert warehouse.generation == 1
    with warehouse._connection() as old:
        assert old.execute(sql).fetchone() == (200,)
        tables = {
            r[0] for r in old.execute("SELECT name FROM derived.sqlite_master WHERE type='table'")
        }
        assert tables == {r.name for r in RELATIONS}
        with pytest.raises(sqlite3.OperationalError):
            old.execute("CREATE TABLE spare (value)")
        batch = runtime.prepare_staging_batch("sales", verified=True)
        with ThreadPoolExecutor(max_workers=4) as pool:
            change = pool.submit(
                ShadowSwapService(runtime.uow, warehouse).execute_swap,
                principal("admin.gov"),
                batch.swap_request,
            )
            assert change.result(timeout=10).entity.new_domain_epoch == 2
            assert list(pool.map(lambda _: total(), range(16))) == [320] * 16
        assert warehouse.generation == 2 and old.execute(sql).fetchone() == (200,)
        assert len(list(directory.iterdir())) == 2
    assert len(list(directory.iterdir())) == 1
    with warehouse._connection() as latest:
        warehouse.close()
        assert latest.execute(sql).fetchone() == (320,)
    assert not directory.exists()


def test_generation_compensation(runtime: WorkbenchRuntime) -> None:
    warehouse = runtime.warehouse
    batch = runtime.prepare_staging_batch("sales", verified=True)
    request = batch.swap_request
    receipt = warehouse.atomic_swap(
        staging_table=request.staging_table,
        target_derived_table=request.target_derived_table,
        swap_token="audit0001",
    )
    with warehouse._connection() as inflight:
        warehouse.rollback_swap(receipt)
        sql = "SELECT SUM(amount) FROM derived.sales_orders_masked WHERE region='east'"
        assert inflight.execute(sql).fetchone() == (320,)
        with warehouse._connection() as rolled_back:
            assert rolled_back.execute(sql).fetchone() == (200,)
        assert warehouse.generation == 3


def test_reproducible_manifest_and_source_boundaries(
    runtime: WorkbenchRuntime, tmp_path: Path
) -> None:
    second = tmp_path / "repeat"
    materialize_corpus(second)
    manifest = json.loads((second / ".atlasrag-mcp.json").read_bytes())["documents"]
    assert len(manifest) == 90 and {d["classification"] for d in manifest} == {
        v.value for v in ClearanceLevel
    }
    assert Counter(Path(p.path).suffix for p in PUBLICATIONS) == {
        ".pdf": 20,
        ".docx": 18,
        ".xlsx": 18,
        ".md": 18,
        ".txt": 16,
    }
    assert all(
        (second / p.path).read_bytes() == (tmp_path / "knowledge" / p.path).read_bytes()
        for p in PUBLICATIONS
    )
    for condition in (
        lambda rule: rule == "history",
        lambda rule: rule not in {"normal", "history"},
    ):
        subset = [p for p in PUBLICATIONS if condition(p.rule)]
        assert (
            len(subset) == 15
            and len({Path(p.path).suffix for p in subset}) == 5
            and len({p.relation.domain for p in subset}) == 5
        )


def test_source_and_portal_boundary() -> None:
    root = Path(__file__).resolve().parents[2]
    forbidden = re.compile(r"d[e]mo|\u6f14\u793a", re.I)
    paths = [
        p
        for folder in ("services/workbench", "tests/stage5c_data")
        for p in (root / folder).rglob("*")
        if p.suffix in {".py", ".html", ".css", ".js"}
    ]
    paths.append(root / "docs/stages/stage-05c-data-report.md")
    for p in paths:
        assert not forbidden.search(p.read_text()), p
    js = (root / "services/workbench/static/app.js").read_text()
    assert "innerHTML" not in js


def test_target_cells_history_and_current_formula() -> None:
    from services.control_plane.services.conflict_detector import evaluate_metric_evidence
    from tests.unit.test_conflict_and_fanout import item
    from tests.unit.test_repositories_uow import metric

    m = metric().model_copy(update={"sql_expression": "SUM(amount)", "unit": "CNY"})
    header = "| 指标编码 | 现行公式 | 计量单位 |\n"
    for text, expected in (
        (
            header
            + f"| another_metric | AVG(amount) | USD |\n| {m.metric_code} | =SUM(amount) → 180 | CNY |",
            "LOW",
        ),
        (header + f"| {m.metric_code} | =AVG(amount) → 90 | CNY |", "CRITICAL"),
        ("## 旧口径\n```sql\nAVG(amount)\n```\n## 现行口径\nFormula: SUM(amount)", "LOW"),
        ("历史口径：SUM(amount)；现行公式：SUM(amount-refund_amount)", "CRITICAL"),
    ):
        alert = evaluate_metric_evidence(m, item(text), trace_id="table_review")
        assert alert and alert.conflict_severity == expected
