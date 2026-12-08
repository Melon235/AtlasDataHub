"""Offline contract and publication checks for optional model and retrieval services."""

import json
import secrets
import socket
import sys
from collections import Counter
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from scripts import export_enterprise_corpus, run_workbench
from services.assistant.llm_adapter import (
    IntranetSynthesisError,
    OpenAiCompatibleLlmConfig,
    OpenAiCompatibleQueryPlanner,
    OpenAiCompatibleSynthesizer,
    load_llm_config_from_env,
)
from services.assistant.service import AssistantOrchestrationService
from services.assistant.state import AssistantExecutionOutput, AssistantQueryRequest
from services.control_plane.auth.jwt_auth import JwtAuthService
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    LocalEvidenceItem,
    McpTargetAudience,
    Principal,
)
from services.data_mcp.server import create_data_mcp_app
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5a.test_assistant import _lifespan
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import DATA, RAG, evidence, frame, rag_payload

LOCAL = "http://127.0.0.1:11434/v1/chat/completions"
PUBLIC = "https://api.deepseek.com/chat/completions"
MARKS = {
    "rank": 1,
    "dense_score": 0.87,
    "bm25_score": 11.2,
    "fusion_score": 0.032,
    "rerank_score": 0.94,
}
SQL = "SELECT SUM(amount) AS value FROM derived.sales_orders_masked"


def model_reply(obj: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(obj)}}]})


@pytest.mark.parametrize(
    "endpoint,external",
    [
        (PUBLIC, False),
        (PUBLIC.replace("https:", "http:"), True),
        ("https://name@models.internal/chat", True),
        (LOCAL + "\n", False),
        ("http://[::ffff:169.254.169.254]/v1", False),
        ("http://0.0.0.0/v1", True),
    ],
)
def test_endpoint_rejected(endpoint: str, external: bool) -> None:
    with pytest.raises(ValidationError):
        OpenAiCompatibleLlmConfig(
            enabled=True, endpoint_url=endpoint, allow_external_https=external
        )


def test_environment_opt_in_and_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ATLAS_LLM_ENABLED", raising=False)
    assert not load_llm_config_from_env().enabled
    for k, v in {
        "ENABLED": "true",
        "ENDPOINT_URL": PUBLIC,
        "MODEL": "deepseek-chat",
        "ALLOW_EXTERNAL_HTTPS": "true",
        "ALLOWED_HOSTS": "api.deepseek.com",
        "PLANNER_ENABLED": "true",
        "API_KEY": "test-secret-token",
    }.items():
        monkeypatch.setenv("ATLAS_LLM_" + k, v)
    cfg = load_llm_config_from_env()
    assert cfg.enabled and cfg.planner_enabled and isinstance(cfg.api_key, SecretStr)
    assert cfg.api_key.get_secret_value() not in repr(cfg) + cfg.model_dump_json()
    assert OpenAiCompatibleLlmConfig(enabled=True, endpoint_url=LOCAL).api_key is None
    monkeypatch.setenv("ATLAS_LLM_ALLOWED_HOSTS", "another.internal")
    with pytest.raises(ValueError, match="INVALID_LLM_CONFIGURATION"):
        load_llm_config_from_env()


@pytest.mark.parametrize(
    "text",
    [
        "L9",
        "WEB#1",
        "https://outside.invalid",
        "[资料](//outside.invalid)",
        "<img src=x>",
        "www.invalid",
        "L&#57;",
    ],
)
async def test_answer_guard_and_local_fallback(text: str) -> None:
    cfg = OpenAiCompatibleLlmConfig(enabled=True, endpoint_url=LOCAL)
    transport = httpx.MockTransport(
        lambda _: model_reply({"web_invoked": False, "answer_markdown": text})
    )
    out = AssistantExecutionOutput(
        status="OK", rag_evidence=(LocalEvidenceItem.model_validate(evidence()),)
    )
    result = await OpenAiCompatibleSynthesizer(cfg, transport=transport).synthesize(out)
    assert (result.mode, result.model, result.notice) == (
        "local",
        None,
        "LLM_SYNTHESIS_FALLBACK_TO_LOCAL",
    )
    with pytest.raises(IntranetSynthesisError):
        await OpenAiCompatibleSynthesizer(
            cfg.model_copy(update={"fallback_to_local": False}), transport=transport
        ).synthesize(out)


@pytest.mark.parametrize("status", ["DENIED", "TERMINAL_BLOCK", "SECURITY_BLOCKED"])
async def test_no_model_request_on_denial(status: str) -> None:
    synth = OpenAiCompatibleSynthesizer(
        OpenAiCompatibleLlmConfig(enabled=True, endpoint_url=LOCAL),
        transport=httpx.MockTransport(lambda _: pytest.fail("unexpected model request")),
    )
    with pytest.raises(IntranetSynthesisError):
        await synth.synthesize(AssistantExecutionOutput.model_validate({"status": status}))


@pytest.mark.parametrize(
    "case",
    ["accepted", "blocked", "revoked_before", "revoked_after", "malformed_plan", "strict_failure"],
)
async def test_governed_model_query(tmp_path: Path, case: str) -> None:
    runtime = WorkbenchRuntime(tmp_path / "knowledge", hash_salt="local-only-salt")
    principal = Principal(
        principal_id="alice.east",
        subject="alice.east",
        roles=("sales-reader", "sales-east", "analyst"),
        authorized_domains=("sales",),
        clearance=ClearanceLevel.INTERNAL,
    )
    trace = "s6_" + case
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True,
        planner_enabled=True,
        endpoint_url=LOCAL,
        api_key=SecretStr("ephemeral-test-key"),
        fallback_to_local=case != "strict_failure",
    )
    calls: list[str] = []

    def revoke() -> None:
        with runtime.uow() as u:
            u.domains.bump_domain_epoch("sales")
            u.commit()

    def model(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        assert (
            req.headers["Authorization"] == "Bearer ephemeral-test-key"
            and "Cookie" not in req.headers
        )
        assert (
            body["response_format"] == {"type": "json_object"}
            and body["temperature"] == 0
            and not body["stream"]
        )
        prompt = json.loads(body["messages"][1]["content"])
        if "catalog" in prompt:
            calls.append("plan")
            assert {row["domain"] for row in prompt["catalog"]} == {"sales"}
            assert all(row["table"].startswith("derived.") for row in prompt["catalog"])
            assert not any(
                term in str(prompt)
                for term in (
                    "customer_phone_raw",
                    "raw_restricted",
                    "staging_derived",
                    "finance_revenue_ledger",
                    "region =",
                )
            )
            assert any(
                row["table"] == "derived.sales_orders_masked" and "amount" in row["columns"]
                for row in prompt["catalog"]
            )
            if case == "malformed_plan":
                return model_reply({"unexpected": True})
            sql = (
                SQL
                if case != "blocked"
                else "SELECT amount FROM derived.finance_revenue_ledger_masked"
            )
            return model_reply({"metric_code": None, "candidate_sql": sql, "rag_query": "本地制度"})
        calls.append("answer")
        assert prompt["question"] and prompt["rag_evidence"][0]["ranking_metadata"] == MARKS
        assert "compiled_sql" not in str(prompt) and "ephemeral-test-key" not in str(prompt)
        if case == "revoked_after":
            revoke()
        if case == "strict_failure":
            return httpx.Response(429)
        return model_reply({"answer_markdown": "本期合计见本地依据 L1。", "web_invoked": False})

    auth = JwtAuthService(AUTH)

    def rag(req: httpx.Request) -> httpx.Response:
        ctx = auth.verify_internal_mcp_token(
            req.headers["Authorization"], expected_audience=McpTargetAudience.RAG_MCP
        )
        assert ctx.trace_id == trace and ctx.mcp_session_id == "mcp_" + trace
        if case == "revoked_before":
            revoke()
        payload = rag_payload() | {
            "trace_id": trace,
            "evidence_items": [evidence() | {"ranking_metadata": MARKS}],
        }
        return httpx.Response(200, json=frame(json.loads(req.content)["id"], payload))

    app = create_data_mcp_app(
        AUTH,
        uow_factory=runtime.uow,
        warehouse_executor=runtime.warehouse,
        show_local_query_plan=True,
    )
    try:
        async with (
            _lifespan(app),
            DataMcpClient(
                DATA, auth, transport=httpx.ASGITransport(app=app), show_local_query_plan=True
            ) as data,
            AtlasRagMcpClient(RAG, auth, transport=httpx.MockTransport(rag)) as rag_client,
        ):
            stub = httpx.MockTransport(model)
            service = AssistantOrchestrationService(
                DualMcpFanOutCoordinator(data, rag_client),
                data,
                runtime.uow,
                OpenAiCompatibleSynthesizer(cfg, transport=stub),
                OpenAiCompatibleQueryPlanner(cfg, transport=stub),
            )
            result = await service.query(
                principal, AssistantQueryRequest(question="对比本期业务表现"), trace
            )
        with runtime.uow() as u:
            assert u.audit_traces.get_by_trace_id(trace).status_code == result.status
        if case == "blocked":
            assert (
                calls == ["plan"]
                and result.status == "TERMINAL_BLOCK"
                and result.retry_budget == 0
                and result.attempts == 1
            )
            assert (
                not result.rag_evidence
                and not result.llm_planner_used
                and result.synthesizer_model is None
            )
        elif case.startswith("revoked"):
            assert calls == (["plan"] if case == "revoked_before" else ["plan", "answer"])
            assert result.status == "DENIED" and not result.sql_panel and not result.rag_evidence
        elif case == "strict_failure":
            assert result.status == "DEGRADED"
        else:
            assert calls == ["plan", "answer"] and result.status == "OK"
            assert (
                result.synthesizer_mode == "api"
                and result.synthesizer_model == cfg.model
                and not result.web_invoked
            )
            assert result.llm_planner_used == (case == "accepted")
            if case == "accepted":
                assert result.sql_panel and result.sql_panel.rows == ((200,),)
                sql = result.sql_panel.compiled_sql or ""
                assert "east" in sql and "LIMIT" in sql.upper()
            assert result.rag_evidence[0].ranking_metadata.model_dump() == MARKS
    finally:
        runtime.warehouse.close()


def test_shared_stack_reuses_export_without_local_rag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "knowledge"
    monkeypatch.setattr(sys, "argv", ["export_enterprise_corpus", "--output-dir", str(root)])
    export_enterprise_corpus.main()
    manifest = (root / ".atlasrag-mcp.json").read_bytes()
    docs = json.loads(manifest)["documents"]
    assert Counter(Path(d["path"]).suffix for d in docs) == {
        ".pdf": 20,
        ".docx": 18,
        ".xlsx": 18,
        ".md": 18,
        ".txt": 16,
    }
    assert all((root / d["path"]).is_file() and d["acl_principals"] for d in docs)
    with pytest.raises(FileExistsError):
        export_enterprise_corpus.main()
    source = root / "sales/revenue_policy.md"
    source.write_text("已发布修订", encoding="utf-8")
    monkeypatch.setenv("S6_ISOLATED_SIGNER", secrets.token_hex(32))
    stack = run_workbench.WorkbenchStack(
        rag_mcp_url="http://127.0.0.1:9922/mcp",
        knowledge_dir=root,
        jwt_secret_env="S6_ISOLATED_SIGNER",
        no_dagster=True,
    )
    monkeypatch.setattr(run_workbench, "executable_path", lambda: "atlasrag")
    monkeypatch.setattr(stack, "_start_supervisor", lambda: tmp_path)
    monkeypatch.setattr(stack, "_child", lambda *_: pytest.fail("unexpected child service"))
    monkeypatch.setattr(stack, "_serve", MagicMock())
    ready = MagicMock()
    monkeypatch.setattr(stack, "_ready", ready)
    monkeypatch.setattr(socket, "socket", MagicMock())
    with stack:
        assert ready.call_args_list[0].args[0] == stack.config.rag_mcp_url
    assert (
        source.read_text() == "已发布修订"
        and (root / ".atlasrag-mcp.json").read_bytes() == manifest
    )


async def test_control_plane_shared_peer_wiring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from services.control_plane import main
    from services.control_plane.auth.jwt_auth import JwtAuthConfig
    from services.mcp_clients.transport import McpEndpointConfig
    from services.workbench.contracts import WorkbenchConfig

    runtime = WorkbenchRuntime(tmp_path / "knowledge", hash_salt="offline-masking-salt")
    peer = "http://127.0.0.1:9902/mcp"
    shared_auth = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    verifier = JwtAuthService(shared_auth)

    def reply(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == peer
        ctx = verifier.verify_internal_mcp_token(
            request.headers["Authorization"], expected_audience=McpTargetAudience.RAG_MCP
        )
        assert ctx.principal.principal_id == "alice.east"
        payload = rag_payload() | {
            "trace_id": ctx.trace_id,
            "evidence_items": [evidence() | {"ranking_metadata": MARKS}],
        }
        return httpx.Response(200, json=frame(json.loads(request.content)["id"], payload))

    def rag_client(config: McpEndpointConfig, auth: JwtAuthService) -> AtlasRagMcpClient:
        return AtlasRagMcpClient(config, auth, transport=httpx.MockTransport(reply))

    monkeypatch.setattr(main, "AtlasRagMcpClient", rag_client)
    monkeypatch.setenv("WORKBENCH_PASSWORD_ALICE_EAST", "session-test-password")

    def synth(config: OpenAiCompatibleLlmConfig) -> OpenAiCompatibleSynthesizer:
        return OpenAiCompatibleSynthesizer(
            config,
            transport=httpx.MockTransport(
                lambda _: model_reply({"answer_markdown": "本地依据 L1。", "web_invoked": False})
            ),
        )

    monkeypatch.setattr(main, "OpenAiCompatibleSynthesizer", synth)
    cfg = OpenAiCompatibleLlmConfig(enabled=True, endpoint_url=LOCAL, model="internal-model")
    app = main.create_control_plane_app(
        AUTH,
        runtime.uow,
        workbench_enabled=True,
        workbench_config=WorkbenchConfig(rag_mcp_url=peer),
        rag_auth_config=shared_auth,
        llm_config=cfg,
    )
    try:
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://localhost"
            ) as browser,
        ):
            assert (await browser.get("/api/v1/assistant/runtime")).status_code == 401
            login = await browser.post(
                "/api/auth/login",
                json={"username": "alice.east", "password": "session-test-password"},
            )
            login.raise_for_status()
            headers = {"Authorization": "Bearer " + login.json()["access_token"]}
            metadata = await browser.get("/api/v1/assistant/runtime", headers=headers)
            assert metadata.json() == {
                "llm_model": "internal-model",
                "llm_enabled": True,
                "llm_planner_enabled": False,
                "rag_mode": "shared_runtime",
            }
            r = await browser.post(
                "/api/v1/assistant/query", headers=headers, json={"question": "本地制度"}
            )
            r.raise_for_status()
            data = r.json()
            assert (
                data["synthesizer_model"] == "internal-model" and data["synthesizer_mode"] == "api"
            )
            assert (
                data["rag_evidence"][0]["ranking_metadata"] == MARKS
                and data["web_invoked"] is False
            )
    finally:
        runtime.warehouse.close()


@pytest.mark.parametrize("case", ["timeout", "redirect", "limit", "webflag"])
async def test_model_failure_is_sanitized(case: str) -> None:
    seen = []

    def reply(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.host)
        if case == "timeout":
            raise httpx.ReadTimeout("private diagnostic")
        if case == "redirect":
            return httpx.Response(302, headers={"Location": "https://other.invalid"})
        if case == "limit":
            return httpx.Response(200, content=b"x" * 513)
        return model_reply({"web_invoked": True, "answer_markdown": "不可信"})

    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, endpoint_url=LOCAL, max_response_bytes=512, fallback_to_local=False
    )
    with pytest.raises(IntranetSynthesisError) as err:
        await OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(reply)).synthesize(
            AssistantExecutionOutput(status="OK")
        )
    assert seen == ["127.0.0.1"] and "private diagnostic" not in str(err.value)


def test_shared_runtime_loopback_protocol(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI, Request

    from services.control_plane.auth.jwt_auth import JwtAuthConfig
    from tests.stage5a.test_dual_repo_real_http_e2e import port, serve

    control_port = port()
    data_port = port()
    while data_port == control_port:
        data_port = port()
    peer = FastAPI()
    secret = secrets.token_hex(32)
    signer = JwtAuthService(JwtAuthConfig(signing_secret=secret))
    calls: list[str] = []

    @peer.post("/mcp")
    async def retrieve(req: Request) -> dict[str, Any]:
        ctx = signer.verify_internal_mcp_token(
            req.headers["Authorization"], expected_audience=McpTargetAudience.RAG_MCP
        )
        rpc = await req.json()
        assert rpc["params"][
            "name"
        ] == "search_domain_docs" and ctx.principal.authorized_domains == ("sales",)
        calls.append("mcp")
        return frame(
            rpc["id"],
            rag_payload()
            | {
                "trace_id": ctx.trace_id,
                "evidence_items": [evidence() | {"ranking_metadata": MARKS}],
            },
        )

    @peer.post("/v1/chat/completions")
    async def completions(req: Request) -> dict[str, Any]:
        prompt = json.loads((await req.json())["messages"][1]["content"])
        if "catalog" in prompt:
            calls.append("planner")
            result: dict[str, Any] = {
                "metric_code": None,
                "candidate_sql": SQL,
                "rag_query": "本地制度",
            }
        else:
            calls.append("synthesis")
            assert (
                prompt["sql_panel"]["rows"] == [[200]]
                and prompt["rag_evidence"][0]["ranking_metadata"] == MARKS
            )
            result = {"answer_markdown": "合计 200，本地依据 L1。", "web_invoked": False}
        return {"choices": [{"message": {"content": json.dumps(result)}}]}

    monkeypatch.setenv("ATLAS_JWT_SECRET", secret)
    monkeypatch.setenv("WORKBENCH_PASSWORD_ALICE_EAST", "offline-sign-in")
    monkeypatch.setenv("ATLAS_LLM_ENABLED", "true")
    monkeypatch.setenv("ATLAS_LLM_PLANNER_ENABLED", "true")
    monkeypatch.setattr(run_workbench, "executable_path", lambda: sys.executable)
    with serve(peer) as url:
        monkeypatch.setenv("ATLAS_LLM_ENDPOINT_URL", url + "/v1/chat/completions")
        with (
            run_workbench.WorkbenchStack(
                control_port=control_port,
                data_port=data_port,
                rag_mcp_url=url + "/mcp",
                no_dagster=True,
                knowledge_dir=tmp_path / "knowledge",
            ) as stack,
            httpx.Client(base_url=stack.url, trust_env=False, timeout=15) as browser,
        ):
            login = browser.post(
                "/api/auth/login", json={"username": "alice.east", "password": "offline-sign-in"}
            )
            login.raise_for_status()
            response = browser.post(
                "/api/v1/assistant/query",
                headers={"Authorization": "Bearer " + login.json()["access_token"]},
                json={"question": "对比本期业务表现"},
            )
            response.raise_for_status()
            result = response.json()
            assert calls == ["planner", "mcp", "synthesis"] and result["synthesizer_mode"] == "api"
            assert (
                result["llm_planner_used"]
                and result["rag_evidence"][0]["ranking_metadata"] == MARKS
            )
            js = browser.get("/workbench/assets/app.js")
            js.raise_for_status()
            assert all(score in js.text for score in MARKS if score != "rank")
        assert all(p.poll() is not None for p in stack.processes) and not stack.scratch.exists()
        assert (tmp_path / "knowledge" / ".atlasrag-mcp.json").is_file()


def test_stage6_copy_and_safe_dom() -> None:
    root = Path(__file__).resolve().parents[2]
    for relative in (
        "services/assistant/llm_adapter.py",
        "scripts/export_enterprise_corpus.py",
        "docs/guides/real-model-runtime.md",
        "docs/stages/stage-06-real-models-report.md",
        "services/workbench/static/index.html",
        "services/workbench/static/app.js",
        "services/workbench/static/app.css",
    ):
        content = (root / relative).read_text().casefold()
        assert all(term not in content for term in ("de" + "mo", "\u6f14\u793a"))
        if relative.endswith(".js"):
            assert "innerhtml" not in content
