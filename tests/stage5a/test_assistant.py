import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from starlette.types import ASGIApp, Message

from services.assistant.graph import build_assistant_graph
from services.assistant.llm_adapter import (
    IntranetOpenAiCompatibleConfig,
    IntranetOpenAiCompatibleSynthesizer,
    IntranetSynthesisError,
)
from services.assistant.service import AssistantOrchestrationService
from services.assistant.state import (
    AssistantExecutionOutput,
    AssistantGraphState,
    AssistantPlan,
    AssistantQueryRequest,
    AssistantSqlPanel,
)
from services.assistant.synthesizer import DeterministicLocalSynthesizer
from services.control_plane.auth.jwt_auth import JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import LineageSubgraph, RetryClass, SqlDecisionOutcome
from services.control_plane.seed import DEMO_PERSONAS, seed_control_plane_uow
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import stage13_document_id
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from tests.stage5a.warehouse import ObservedWarehouse
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, RAG, evidence, frame, rag_payload
from tests.unit.test_repositories_uow import FakeConnection


@pytest.mark.parametrize("recover", [True, False])
async def test_graph_frames_and_bounded_repair(recover: bool) -> None:
    class Port:
        async def prepare(self, plan: AssistantPlan) -> AssistantPlan:
            return plan

        async def execute(self, plan: AssistantPlan, attempt: int) -> AssistantExecutionOutput:
            if attempt == 2 and recover:
                assert plan.sql == "SELECT SUM(amount) FROM derived_sales.orders_masked"
                return AssistantExecutionOutput(status="OK")
            return AssistantExecutionOutput(
                status="DENIED",
                sql_panel=AssistantSqlPanel(
                    reason_code="REPAIRABLE_REJECT",
                    decision_outcome=SqlDecisionOutcome.REPAIRABLE_REJECT,
                    retry_class=RetryClass.SCHEMA_MISMATCH_REPAIRABLE,
                ),
            )

        async def schema(self, plan: AssistantPlan) -> tuple[str, tuple[str, ...]]:
            return "derived_sales.orders_masked", ("amount", "region")

        async def lineage(self, asset_id: str) -> LineageSubgraph:
            pytest.fail("unexpected lineage")

    graph = build_assistant_graph(Port(), DeterministicLocalSynthesizer())
    state: AssistantGraphState = {
        "request": AssistantQueryRequest(
            question="销售额", sql_override="SELECT SUM(amunt) FROM orders_masked"
        ).model_dump(mode="json"),
        "principal": DEMO_PERSONAS["alice"].model_dump(mode="json"),
        "trace_id": "assistant_test",
    }
    async for snapshot in graph.astream(state, stream_mode="values"):
        assert json.loads(json.dumps(snapshot)) == snapshot
    result = snapshot["response"]
    assert result["attempts"] == 2 and result["retry_budget"] == 0
    assert result["graph_trace"] == [
        "route_intent",
        "prepare_execution",
        "execute_fanout",
        "rewrite_retryable_sql",
        "execute_fanout",
        "synthesize_answer",
    ]
    assert result["status"] == ("OK" if recover else "DENIED")


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://example.org",
        "http://169.254.169.254",
        "https://user@localhost",
        "ftp://127.0.0.1",
        "https://8.8.8.8",
        "http://localhost/#bad",
    ],
)
def test_intranet_boundary(endpoint: str) -> None:
    with pytest.raises((ValidationError, ValueError)):
        IntranetOpenAiCompatibleConfig(enabled=True, endpoint_url=endpoint)


async def test_intranet_default_and_citations() -> None:
    output = AssistantExecutionOutput(status="OK")
    with pytest.raises(IntranetSynthesisError):
        await IntranetOpenAiCompatibleSynthesizer(IntranetOpenAiCompatibleConfig()).synthesize(
            output
        )

    def handler(r: httpx.Request) -> httpx.Response:
        assert r.url.host == "127.0.0.1"
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {"web_invoked": False, "answer_markdown": "引用 L9"}
                            )
                        }
                    }
                ]
            },
        )

    with pytest.raises(IntranetSynthesisError):
        await IntranetOpenAiCompatibleSynthesizer(
            IntranetOpenAiCompatibleConfig(
                enabled=True, endpoint_url="http://localhost/v1/chat/completions"
            ),
            transport=httpx.MockTransport(handler),
        ).synthesize(output)


@pytest.mark.parametrize(
    "case",
    [
        "conflict",
        "terminal",
        "partial",
        "degraded",
        "scope",
        "query_scope",
        "security",
        "stale",
        "inactive",
        "staging",
        "low_clearance",
        "bob",
        "admin",
        "repair",
        "sql_only_repair",
        "empty",
    ],
)
async def test_offline_stack(case: str) -> None:
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with factory() as u:
        seed_control_plane_uow(u)
        assert u.domains.get_domain_epochs(("hr", "sales", "finance")) == {
            "hr": 1,
            "sales": 1,
            "finance": 1,
        }
        u.commit()
    if case == "inactive":
        with factory() as u:
            old = u.domains.get_by_id("sales")
            audit = u.audit_traces.get_by_trace_id("demo_seed_sales").model_copy(
                update={"trace_id": "disable_sales", "mcp_session_id": "mcp_disable_sales"}
            )
            u.domains.upsert(old.model_copy(update={"is_active": False}), audit=audit)
            u.commit()
    auth = JwtAuthService(AUTH)
    warehouse = ObservedWarehouse()
    app = create_data_mcp_app(AUTH, uow_factory=factory, warehouse_executor=warehouse)
    asked = asyncio.Event()
    settled = asyncio.Event()
    trace = "stage5a_test_" + case

    async def rag_handler(r: httpx.Request) -> httpx.Response:
        asked.set()
        if case == "terminal":
            try:
                await asyncio.Event().wait()
            finally:
                settled.set()
        if case in ("partial", "degraded"):
            raise httpx.ReadTimeout("simulated")
        payload = rag_payload() | {
            "trace_id": trace,
            "evidence_items": [
                evidence()
                | {
                    "document_id": stage13_document_id("sales/revenue_policy.md"),
                    "content": "销售额\nFormula: SUM(amount - refund_amount)",
                }
            ],
        }
        if case == "security":
            payload["web_invoked"] = True
        if case in ("empty", "bob"):
            payload.update(
                status="EMPTY", reason_code="AUTHORIZED_EMPTY_RETRIEVAL", evidence_items=[]
            )
        return httpx.Response(200, json=frame(json.loads(r.content)["id"], payload))

    # FastMCP's task group and the transport run on the same event loop.
    async with (
        _lifespan(app),
        DataMcpClient(DATA, auth, transport=httpx.ASGITransport(app=app)) as data,
        AtlasRagMcpClient(RAG, auth, transport=httpx.MockTransport(rag_handler)) as rag,
    ):

        class RevokeWhileAnswering(DeterministicLocalSynthesizer):
            async def synthesize(self, output: AssistantExecutionOutput) -> str:
                assert output.sql_panel and output.sql_panel.rows
                with factory() as u:
                    u.domains.bump_domain_epoch("sales")
                    u.commit()
                return await super().synthesize(output)

        svc = AssistantOrchestrationService(
            DualMcpFanOutCoordinator(data, rag),
            data,
            factory,
            synthesizer=RevokeWhileAnswering() if case == "stale" else None,
        )
        cp = create_control_plane_app(AUTH, factory, assistant_service=svc)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=cp), base_url="http://local"
        ) as client:
            p = DEMO_PERSONAS[
                "admin" if case == "staging" else case if case in ("bob", "admin") else "alice"
            ]
            tok = await client.post(
                "/api/auth/demo-token",
                json=p.model_dump(
                    mode="json",
                    include={"principal_id", "roles", "authorized_domains", "clearance"},
                ),
            )
            req: dict[str, Any] = {
                "question": "华东销售额",
                "include_lineage_asset_id": "orders_masked",
            }
            if case == "terminal":
                req.update(sql_override="SELECT * FROM raw_restricted.hr_payroll")
            if case == "low_clearance":
                req.update(requested_max_clearance="PUBLIC_INTERNAL")
            if case == "staging":
                req.update(
                    sql_override="SELECT amount FROM staging_derived.sales_orders_masked_staging"
                )
            if case == "scope":
                req.update(requested_domains=["hr"])
            if case == "sql_only_repair":
                req = {
                    "question": "按此查询",
                    "sql_override": "SELECT SUM(amunt) FROM derived_sales.orders_masked",
                }
            if case == "repair":
                req.update(sql_override="SELECT SUM(amunt) FROM derived_sales.orders_masked")
            if case == "bob":
                req = {"question": "利润率", "include_lineage_asset_id": "revenue_ledger_masked"}
            if case == "admin":
                req = {"question": "血缘", "include_lineage_asset_id": "revenue_ledger_masked"}
            if case in ("degraded", "empty"):
                req = {"question": "本地政策"}
            r = await client.post(
                "/api/v1/assistant/query",
                params={"requested_domains": "hr"} if case == "query_scope" else {},
                json=req,
                headers={
                    "X-Trace-Id": trace,
                    "Authorization": "Bearer " + tok.json()["access_token"],
                },
            )
            if case == "query_scope":
                assert r.status_code == 403 and r.json()["reason_code"] == "AUTHORIZATION_DENIED"
                with factory() as u:
                    assert u.audit_traces.get_by_trace_id(trace).status_code == "DENIED"
                assert not asked.is_set()
                return
            assert r.status_code == 200, r.text
            body = r.json()
            with factory() as u:
                record = u.audit_traces.get_by_trace_id(trace)
                assert record.status_code == body["status"] and not record.web_invoked
            if case == "stale":
                assert (
                    body["status"] == "DENIED"
                    and body["boundary_notice"] == "STALE_AUTHORIZATION_EPOCH"
                )
                assert (
                    not body["rag_evidence"]
                    and body["sql_panel"] is None
                    and not body["lineage_summary"]
                )
                assert not record.local_citation_ids and record.conflict_severity == "NONE"
            elif case == "security":
                assert (
                    body["status"] == "SECURITY_BLOCKED"
                    and body["retry_budget"] == 0
                    and not body["rag_evidence"]
                    and body["sql_panel"] is None
                )
            elif case in ("scope", "inactive", "low_clearance"):
                assert body["status"] == "DENIED" and not asked.is_set()
            elif case == "staging":
                assert body["status"] == "TERMINAL_BLOCK" and body["retry_budget"] == 0
            elif case == "terminal":
                assert warehouse.compiled == []
                assert (
                    body["status"] == "TERMINAL_BLOCK"
                    and settled.is_set()
                    and body["sibling_cancelled"]
                )
                assert (
                    body["retry_budget"] == 0
                    and not body["rag_evidence"]
                    and "hr_payroll" not in r.text
                )
            elif case == "conflict":
                assert len(warehouse.compiled) == 1
                compiled = warehouse.compiled[0]
                assert (
                    "region" in compiled
                    and "'east'" in compiled
                    and "OFFSET 0" in compiled
                    and "LIMIT 1000" in compiled
                )
                assert body["max_conflict_severity"] == "CRITICAL" and body["sql_panel"][
                    "rows"
                ] == [[200.0]], body
                assert (
                    body["lineage_summary"]["redacted_node_count"] >= 1
                    and "raw_restricted" not in r.text
                )
            elif case in ("sql_only_repair", "repair"):
                assert body["sql_panel"]["target_table"] == "derived_sales.orders_masked"
                assert body["attempts"] == 2 and body["sql_panel"]["rows"] == [[200.0]], body
            elif case == "partial":
                assert (
                    body["status"] == "PARTIAL_OK"
                    and body["sql_panel"]["rows"]
                    and body["boundary_notice"]
                )
            elif case in ("degraded", "empty"):
                assert body["status"] == case.upper()
            elif case == "admin":
                assert "raw_restricted.hr_payroll" in r.text and "sales_orders_raw" in r.text, body
            else:
                assert (
                    body["sql_panel"]["rows"] == [[20.0]]
                    and body["lineage_summary"]["redacted_node_count"] > 0
                )


@asynccontextmanager
async def _lifespan(app: ASGIApp) -> AsyncIterator[None]:
    incoming: asyncio.Queue[Message] = asyncio.Queue()
    outgoing: asyncio.Queue[Message] = asyncio.Queue()
    task = asyncio.ensure_future(app({"type": "lifespan", "state": {}}, incoming.get, outgoing.put))
    await incoming.put({"type": "lifespan.startup"})
    try:
        assert (await asyncio.wait_for(outgoing.get(), 3))["type"] == "lifespan.startup.complete"
        yield
    finally:
        await incoming.put({"type": "lifespan.shutdown"})
        await asyncio.wait_for(task, 3)


def test_api_auth_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATA_MCP_URL", raising=False)
    with TestClient(create_control_plane_app(AUTH)) as c:
        req = {"question": "销售额"}
        assert c.post("/api/v1/assistant/query", json=req).status_code == 401
        token = c.post("/api/auth/demo-token", json={"authorized_domains": ["sales"]}).json()[
            "access_token"
        ]
        r = c.post(
            "/api/v1/assistant/query", json=req, headers={"Authorization": "Bearer " + token}
        )
        assert r.status_code == 503 and r.json()["reason_code"] == "ASSISTANT_UNCONFIGURED"


def test_first_generation_cannot_replace_existing_grants() -> None:
    store = InMemoryControlPlaneStore()
    with InMemoryControlPlaneUnitOfWork(store) as u:
        seed_control_plane_uow(u)
        u.commit()
    with InMemoryControlPlaneUnitOfWork(store) as u:
        u.domains.bump_domain_epoch("sales")
        with pytest.raises(EntityConflictError):
            seed_control_plane_uow(u)
        assert u.domains.get_by_id("sales").domain_epoch == 2


def test_postgres_bootstrap_delegates_transaction_to_caller() -> None:
    store = InMemoryControlPlaneStore()
    conn = FakeConnection()
    with InMemoryControlPlaneUnitOfWork(store) as u:
        seed_control_plane_uow(u)
        for binding in (
            "binding_sales_orders_masked_staging",
            "binding_orders_masked",
            "binding_east_sales_summary",
            "binding_payroll_masked_v1",
            "binding_revenue_ledger_masked",
            "ledger_input_0",
            "ledger_input_1",
        ):
            parent = u.data_assets.get_by_id(u.asset_bindings.get_by_id(binding).asset_id)
            conn.results.append([parent.model_dump(mode="json")])
    with PostgresControlPlaneUnitOfWork(conn) as pg:
        seed_control_plane_uow(pg)
        assert conn.commits == 0 and conn.rollbacks == 0
        pg.commit()
    assert not conn.results and conn.commits == 1
    assert not any("UPDATE domains" in sql for sql, _ in conn.calls)


@pytest.mark.parametrize("scenario", ["accepted", "redirect", "oversized", "external_source"])
async def test_intranet_bounded_publication(scenario: str) -> None:
    called = 0

    def handle(req: httpx.Request) -> httpx.Response:
        nonlocal called
        called += 1
        assert req.url.host == "10.1.2.3"
        if scenario == "redirect":
            return httpx.Response(302, headers={"Location": "https://example.org"})
        answer = {
            "accepted": "本地汇总完成。",
            "external_source": "WEB#6",
            "oversized": "内" * 1000,
        }[scenario]
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps({"answer_markdown": answer, "web_invoked": False})
                        }
                    }
                ]
            },
        )

    synth = IntranetOpenAiCompatibleSynthesizer(
        IntranetOpenAiCompatibleConfig(
            enabled=True,
            endpoint_url="https://10.1.2.3/v1/chat/completions",
            allowed_hosts=("10.1.2.3",),
            max_response_bytes=512,
        ),
        transport=httpx.MockTransport(handle),
    )
    out = AssistantExecutionOutput(status="OK")
    if scenario == "accepted":
        assert await synth.synthesize(out) == "本地汇总完成。"
    else:
        with pytest.raises(IntranetSynthesisError):
            await synth.synthesize(out)
    assert called == 1
