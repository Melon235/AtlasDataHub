"""Exercise the real shared-session route and both provider phases without network access."""

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from services.assistant.llm_adapter import (
    OpenAiCompatibleLlmConfig,
    OpenAiCompatibleQueryPlanner,
    OpenAiCompatibleSynthesizer,
)
from services.assistant.service import AssistantOrchestrationService
from services.control_plane.auth.jwt_auth import JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import ClearanceLevel, McpTargetAudience
from services.control_plane.services.quota import QuotaService
from services.data_mcp.server import create_data_mcp_app
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5a.test_assistant import _lifespan
from tests.stage6.test_real_llm_and_shared_rag import LOCAL, MARKS, SQL
from tests.stage8.test_access import person
from tests.stage11.test_quota import ADMIN
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, RAG, evidence, frame, rag_payload


@pytest.mark.parametrize(
    "case", ["accepted", "missing", "limited", "terminal", "revoked", "unconfirmed", "duplicate"]
)
async def test_billing_on_shared_api(tmp_path: Path, case: str) -> None:
    fixture = WorkbenchRuntime(tmp_path / "knowledge", hash_salt="local-only-salt")
    employee = person("alice.east", "sales-reader", "sales-east", "analyst").model_copy(
        update={"clearance": ClearanceLevel.INTERNAL}
    )
    auth = JwtAuthService(AUTH)
    sessions = SharedSessions(fixture.uow, lambda: auth)
    usage = QuotaService(fixture.uow)
    caller = {"Authorization": "Bearer " + sessions.issue(employee).access_token}
    admin = {
        "Authorization": "Bearer " + sessions.issue(ADMIN).access_token,
        "Idempotency-Key": "configure-quota",
    }
    config = OpenAiCompatibleLlmConfig(
        enabled=True, planner_enabled=True, endpoint_url=LOCAL, model="local-model"
    )
    trace = "s11_" + case
    calls = []

    def rag(req: httpx.Request) -> httpx.Response:
        ctx = auth.verify_internal_mcp_token(
            req.headers["Authorization"], expected_audience=McpTargetAudience.RAG_MCP
        )
        assert ctx.trace_id == trace and ctx.mcp_session_id == "mcp_" + trace
        payload = rag_payload() | {
            "trace_id": trace,
            "evidence_items": [evidence() | {"ranking_metadata": MARKS}],
        }
        return httpx.Response(200, json=frame(json.loads(req.content)["id"], payload))

    started = asyncio.Event()
    answer = asyncio.Event()

    async def model(req: httpx.Request) -> httpx.Response:
        assert not req.headers.get("Authorization")
        assert req.headers["X-Client-Request-Id"] in {
            c.record_id for c in usage.history(employee) if c.state == "SENT"
        }
        payload = json.loads(json.loads(req.content)["messages"][1]["content"])
        if "catalog" in payload:
            calls.append("PLAN")
            if case == "duplicate":
                started.set()
                await asyncio.wait_for(answer.wait(), 8)
            sql = (
                SQL
                if case != "terminal"
                else "SELECT amount FROM derived.finance_revenue_ledger_masked"
            )
            text = json.dumps({"metric_code": None, "candidate_sql": sql, "rag_query": "本地制度"})
            tokens = 31
        else:
            calls.append("ANSWER")
            text = json.dumps({"answer_markdown": "本地依据 L1。", "web_invoked": False})
            tokens = 53
        info = None if case == "unconfirmed" and tokens == 53 else {"total_tokens": tokens}
        return httpx.Response(
            200, json={"choices": [{"message": {"content": text}}], "usage": info}
        )

    data_app = create_data_mcp_app(
        AUTH,
        uow_factory=fixture.uow,
        warehouse_executor=fixture.warehouse,
        show_local_query_plan=True,
    )
    try:
        async with (
            _lifespan(data_app),
            DataMcpClient(
                DATA, auth, transport=httpx.ASGITransport(app=data_app), show_local_query_plan=True
            ) as data,
            AtlasRagMcpClient(RAG, auth, transport=httpx.MockTransport(rag)) as knowledge,
        ):
            mock = httpx.MockTransport(model)
            service = AssistantOrchestrationService(
                DualMcpFanOutCoordinator(data, knowledge),
                data,
                fixture.uow,
                OpenAiCompatibleSynthesizer(config, transport=mock),
                OpenAiCompatibleQueryPlanner(config, transport=mock),
            )
            app = create_control_plane_app(
                AUTH,
                fixture.uow,
                assistant_service=service,
                shared_sessions=True,
                llm_config=config,
            )
            async with (
                _lifespan(app),
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://local/api/v1/"
                ) as api,
            ):
                assert (await api.get("ai/usage")).status_code == 401
                assert (await api.get("ai/unknown", headers=caller)).status_code == 403
                assert (await api.get("ai/quota", headers=caller)).status_code == 403
                assert (await api.get("ai/dispatch", headers=caller)).status_code == 403
                if case != "missing":
                    budget = 1 if case == "limited" else 1000000
                    body = {
                        "expected_version": 0,
                        "limits": {
                            "user_tokens": budget,
                            "department_tokens": budget,
                            "queue_seconds": 10,
                        },
                    }
                    assert (await api.post("ai/quota", headers=admin, json=body)).status_code == 200
                    assert (await api.post("ai/quota", headers=admin, json=body)).json()["replayed"]
                    assert (await api.get("ai/quota", headers=admin)).json()["version"] == 1
                    assert (await api.get("ai/quota/versions/1", headers=admin)).json()["limits"][
                        "user_tokens"
                    ] == budget
                    assert not (await api.get("ai/dispatch", headers=admin)).json()["occupied"]

                async def ask() -> httpx.Response:
                    return await api.post(
                        "assistant/query",
                        headers=caller | {"X-Trace-Id": trace},
                        json={"question": "对比本期业务表现"},
                    )

                if case == "revoked":
                    busy = usage.reserve(employee, "busy", "PLAN", "local-model", 500)
                    assert usage.start(employee, busy.record_id)
                    task = asyncio.create_task(ask())
                    async with asyncio.timeout(5):
                        while not usage.usage(employee).waiting and not task.done():
                            await asyncio.sleep(0.02)
                    assert usage.usage(employee).waiting == 1
                    sessions.logout(caller["Authorization"])
                    usage.finish(employee, busy.record_id, 4)
                    assert (await task).status_code == 401
                    assert not calls and usage.usage(employee).user_held == 0
                    assert {row.state for row in usage.history(employee)} == {"SETTLED", "REFUNDED"}
                    return
                if case == "duplicate":
                    original = asyncio.create_task(ask())
                    await asyncio.wait_for(started.wait(), 5)
                    try:
                        assert (await ask()).status_code == 409
                        assert usage.usage(employee).running == 1 and calls == ["PLAN"]
                    finally:
                        answer.set()
                    result = await original
                else:
                    result = await ask()
                if case in ("missing", "limited"):
                    assert result.status_code == (503 if case == "missing" else 429)
                    assert result.json()["reason_code"] == (
                        "AI_UNCONFIGURED" if case == "missing" else "AI_USER_BUDGET"
                    )
                    assert not calls
                    with fixture.uow() as tx:
                        assert (
                            tx.audit_traces.get_by_trace_id(trace).status_code
                            == result.json()["reason_code"]
                        )
                    return
                assert result.status_code == 200
                with fixture.uow() as tx:
                    assert (
                        tx.audit_traces.get_by_trace_id(trace).status_code
                        == result.json()["status"]
                    )
                records = await api.get("ai/charges", headers=caller)
                assert records.headers["cache-control"] == "no-store"
                assert "本期业务表现" not in records.text and "reconciliation" not in records.text
                rows = records.json()
                assert {row["phase"] for row in rows} == set(calls) and len(
                    {row["request_id"] for row in rows}
                ) == 1
                assert (await api.get("ai/charges", headers=admin)).json() == []
                totals = (await api.get("ai/usage", headers=caller)).json()
                assert totals["running"] == totals["waiting"] == 0
                if case == "terminal":
                    assert (
                        result.json()["status"] == "TERMINAL_BLOCK"
                        and result.json()["retry_budget"] == 0
                    )
                    assert calls == ["PLAN"] and totals["user_spent"] == 31
                elif case == "unconfirmed":
                    (unknown,) = (await api.get("ai/unknown", headers=admin)).json()
                    assert totals["user_held"] == unknown["planned"] and totals["user_spent"] == 31
                    adjustment = await api.post(
                        "ai/charges/" + unknown["record_id"] + "/reconcile",
                        headers=admin | {"Idempotency-Key": "invoice-998"},
                        json={
                            "expected_version": unknown["version"],
                            "actual": 44,
                            "reference": "receipt 998",
                        },
                    )
                    assert adjustment.status_code == 200
                    assert (
                        usage.usage(employee).user_spent == 75
                        and usage.usage(employee).user_held == 0
                    )
                else:
                    assert result.json()["status"] == "OK" and result.json()["sql_panel"][
                        "rows"
                    ] == [[200]]
                    assert (
                        calls == ["PLAN", "ANSWER"]
                        and totals["user_spent"] == 84
                        and totals["user_held"] == 0
                    )
                    assert (await ask()).status_code == 409
                    assert calls == ["PLAN", "ANSWER"]
    finally:
        fixture.warehouse.close()
