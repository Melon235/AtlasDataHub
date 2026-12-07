"""Offline contract checks for measurements, diagrams and public artifacts."""

import json
import re
from pathlib import Path
from xml.etree import ElementTree

import pytest

from benchmarks.observations import GateFailure, check_canaries, quantiles
from benchmarks.run_all import LAYERS, write_report
from services.assistant.graph import build_assistant_graph
from services.assistant.state import (
    AssistantExecutionOutput,
    AssistantGraphState,
    AssistantPlan,
    AssistantSqlPanel,
)
from services.assistant.synthesizer import DeterministicLocalSynthesizer
from services.control_plane.schemas.contracts import LineageSubgraph, RetryClass, SqlDecisionOutcome
from services.data_mcp.policy_compiler import PolicyCompiler
from tests.unit.test_policy_compiler import snapshot

ROOT = Path(__file__).resolve().parents[2]

# These fixed grammar fixtures are consumed by the parser only, without a DB or HTTP target.
DENIALS = {
    "stack": "SELECT 1; SELECT 2",
    "ddl": "DROP TABLE absent_fixture",
    "dml": "UPDATE absent_fixture SET value=0",
    "catalog": "SELECT id FROM pg_catalog.foo",
    "function": "SELECT version() FROM regions",
    "foreign-domain": "SELECT id FROM derived.staff",
    "unknown-table": "SELECT id FROM unregistered",
    "private-source": "SELECT id FROM raw_restricted.orders",
    "column": "SELECT email FROM orders",
    "predicate": "SELECT id FROM orders WHERE salary > 1",
    "write-target": "SELECT id INTO tmp FROM orders",
    "row-lock": "SELECT id FROM regions FOR SHARE",
    "comment": "SELECT /*+ hint */ id FROM regions",
    "quoted-literal": "SELECT $$fixture$$ FROM regions",
    "length": "x" * 16385,
    "empty": "",
    "cte": "WITH x AS (SELECT id FROM derived.staff) SELECT id FROM x",
    "set-operation": "SELECT id FROM orders UNION SELECT id FROM derived.staff",
    "subquery": "SELECT id FROM orders WHERE id IN (SELECT id FROM derived.staff)",
    "wildcard": "SELECT * FROM orders",
}


@pytest.mark.parametrize("category", list(DENIALS))
async def test_compiler_denial_reaches_sealed_graph(category: str) -> None:
    ctx = snapshot()
    decision = PolicyCompiler.compile(DENIALS[category], ctx)
    assert decision.outcome == SqlDecisionOutcome.TERMINAL_BLOCK and decision.compiled_sql is None
    assert decision.retry_class == RetryClass.TERMINAL_BLOCK

    class Port:
        async def prepare(self, plan: AssistantPlan) -> AssistantPlan:
            return plan

        async def execute(self, plan: AssistantPlan, attempt: int) -> AssistantExecutionOutput:
            assert attempt == 1
            return AssistantExecutionOutput(
                status="TERMINAL_BLOCK",
                sql_panel=AssistantSqlPanel(
                    reason_code=decision.reason_code,
                    retry_class=decision.retry_class,
                    decision_outcome=decision.outcome,
                ),
            )

        async def lineage(self, asset_id: str) -> LineageSubgraph:
            pytest.fail("Terminal lineage")

        async def schema(self, plan: AssistantPlan) -> tuple[str, tuple[str, ...]] | None:
            pytest.fail("Terminal retry")

    graph = build_assistant_graph(Port(), DeterministicLocalSynthesizer())
    state: AssistantGraphState = {
        "trace_id": "offline_terminal",
        "principal": ctx.principal.model_dump(mode="json"),
        "request": {"question": "核验本次决策"},
    }
    response = (await graph.ainvoke(state))["response"]
    assert (
        response["retry_budget"] == 0 and response["attempts"] == 1 and not response["rag_evidence"]
    )
    assert response["graph_trace"][-1] == "emit_terminal_block"


@pytest.mark.parametrize(
    ("account", "marker"),
    [
        ("alice.east", "CNRY_SALES_WEST_7F3A"),
        ("alice.west", "CNRY_SALES_EAST_2C9B"),
        ("bob.finance", "CNRY_HR_CONF_4B8C"),
        ("carol.hr", "CNRY_RAW_PII_1F4A"),
        ("attacker", "CNRY_FIN_CONF_9D1E"),
        ("admin.gov", "CNRY_UNKNOWN_1100"),
    ],
)
def test_deep_response_and_key_scan(account: str, marker: str) -> None:
    with pytest.raises(GateFailure, match="CANARY_SCOPE_VIOLATION"):
        check_canaries(account, {"summary": [{"safe": "quoted " + marker}]})
    with pytest.raises(GateFailure):
        check_canaries(account, {"error": {marker: None}})
    check_canaries("alice.east", {"rows": [["CNRY_SALES_EAST_2C9B"]]})
    check_canaries("alice.west", {"rows": [["CNRY_SALES_WEST_7F3A"]]})


def test_percentiles_and_report(tmp_path: Path) -> None:
    assert quantiles(list(range(1, 101))) == {"p50_ms": 50, "p95_ms": 95, "p99_ms": 99}
    write_report(
        tmp_path,
        dict(
            timestamp_utc="test",
            profile="quick",
            status="FAIL",
            groups={"B1": {"status": "FAIL", "reason": "MISSING_SAMPLES"}},
        ),
    )
    assert json.loads((tmp_path / "latest.json").read_text())["status"] == "FAIL"
    assert len(LAYERS) == len(DENIALS) == 20
    assert all(f"SEC-{i:02}" in (tmp_path / "latest.md").read_text() for i in range(1, 21))


def test_vector_assets_are_self_contained() -> None:
    readme = (ROOT / "README.md").read_text()
    for name in (
        "dual-repo-zero-trust-architecture",
        "dual-mcp-fanout-and-conflict-sequence",
        "dagster-masking-and-shadow-swap",
    ):
        relative = f"docs/architecture/{name}.svg"
        assert relative in readme
        root = ElementTree.parse(ROOT / relative).getroot()
        assert root.tag == "{http://www.w3.org/2000/svg}svg" and root.get("viewBox")
        for item in root.iter():
            assert item.tag.rsplit("}", 1)[-1] not in ("script", "foreignObject", "image")
            for attr, value in item.attrib.items():
                assert not attr.startswith("on") and not re.search(
                    r"(https?:|//|data:|javascript:)", value, re.I
                )


def test_publication_boundaries() -> None:
    ban = re.compile(r"d[e]mo|\u6f14\u793a", re.I)
    roots = [
        "README.md",
        "Makefile",
        "benchmarks",
        "docs/architecture",
        "docs/benchmarks",
        "docs/stages/stage-05d-report.md",
        "tests/integration",
        "tests/stage5d",
        "services/workbench",
    ]
    for entry in roots:
        p = ROOT / entry
        assert p.exists()
        for file in [p] if p.is_file() else p.rglob("*"):
            if file.is_file() and "__pycache__" not in file.parts:
                assert not ban.search(file.read_text()), file.name
    for path in (ROOT / "docs/benchmarks").glob("latest.*"):
        assert not re.search(
            r"/h[o]me/|ey[J][A-Za-z0-9_-]+[.]|postgresql://|(?:Bearer|password) [^\s]+",
            path.read_text(),
            re.I,
        )
