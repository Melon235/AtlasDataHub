"""Offline checks at the model, publication and shared-service trust boundaries."""

import asyncio
import json
import os
import secrets
import socket
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from services.assistant.llm_adapter import (
    IntranetSynthesisError,
    OpenAiCompatibleLlmConfig,
    OpenAiCompatibleQueryPlanner,
    OpenAiCompatibleSynthesizer,
)
from services.assistant.planner import route_intent
from services.assistant.service import _QueryTools
from services.assistant.state import AssistantExecutionOutput, AssistantQueryRequest
from services.control_plane.auth.jwt_auth import (
    InternalMcpAudienceLiteral,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
)
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import LocalEvidenceItem, McpTargetAudience
from services.control_plane.services.governance_service import PersistenceNotConfiguredError
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator
from services.workbench.contracts import WorkbenchConfig
from services.workbench.knowledge_corpus import materialize_corpus
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5c_data.test_catalog import principal
from tests.stage6.test_real_llm_and_shared_rag import LOCAL, PUBLIC, model_reply
from tests.unit.test_dual_mcp_clients import evidence


def answer(text: str) -> httpx.Response:
    return model_reply({"answer_markdown": text, "web_invoked": False})


@pytest.mark.parametrize(
    "text,valid",
    [
        ("核对 SQL1、col1、level1、model2、total100，详见L1。", True),
        ("L9", False),
        ("参见L#2", False),
        ("Ｌ１", False),
        ("WEB#1", False),
        ("[外部材料](https://invalid.test)", False),
        ("&lt;img&gt;", False),
    ],
)
async def test_citation_boundaries(text: str, valid: bool) -> None:
    cfg = OpenAiCompatibleLlmConfig(enabled=True, endpoint_url=LOCAL, fallback_to_local=False)
    synth = OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(lambda _: answer(text)))
    output = AssistantExecutionOutput(
        status="OK", rag_evidence=(LocalEvidenceItem.model_validate(evidence()),)
    )
    if valid:
        assert (await synth.synthesize(output)).text == text
    else:
        with pytest.raises(IntranetSynthesisError):
            await synth.synthesize(output)


async def test_dns_bound_to_connection_and_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, allow_external_https=True, endpoint_url=PUBLIC, fallback_to_local=False
    )
    lookup = AsyncMock(return_value=[(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))])
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", lookup)

    def send(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "8.8.8.8"
        assert request.headers["Host"] == request.extensions["sni_hostname"] == "api.deepseek.com"
        assert request.extensions["timeout"]["read"] == cfg.timeout_seconds
        return answer("当前口径。")

    observed = Mock(side_effect=send)
    synth = OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(observed))
    output = AssistantExecutionOutput(status="OK")
    assert (await synth.synthesize(output)).mode == "api"
    lookup.return_value += [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.1", 443))]
    with pytest.raises(IntranetSynthesisError):
        await synth.synthesize(output)
    assert observed.call_count == 1 and lookup.await_count == 2


@pytest.mark.parametrize(
    "url",
    [
        "http://169.254.169.254",
        "http://224.0.0.1",
        "http://[::]",
        "http://[::ffff:127.0.0.1]",
        "http://[fd00:ec2::254]",
        "http://user@127.0.0.1",
    ],
)
def test_proxy_address_policy(url: str) -> None:
    with pytest.raises(ValidationError):
        OpenAiCompatibleLlmConfig(
            enabled=True,
            endpoint_url=PUBLIC,
            allowed_hosts=("api.deepseek.com",),
            allow_external_https=True,
            proxy_url=url,
        )


async def test_proxy_connect_preserves_provider_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True,
        endpoint_url=PUBLIC,
        api_key=SecretStr("fixture-only-key"),
        allowed_hosts=("api.deepseek.com",),
        allow_external_https=True,
        proxy_url="http://127.0.0.1:12092",
        fallback_to_local=False,
    )
    observed = []

    async def connect(_self: object, request: Any) -> Any:
        observed.append(request.method)
        assert (
            request.method == b"CONNECT"
            and request.url.host == b"127.0.0.1"
            and request.url.port == 12092
        )
        assert request.url.target == b"api.deepseek.com:443"
        assert b"authorization" not in {k.lower() for k, v in request.headers}
        raise httpx.ConnectError("offline connection boundary")

    monkeypatch.setattr(
        "httpcore._async.connection.AsyncHTTPConnection.handle_async_request", connect
    )
    with pytest.raises(IntranetSynthesisError):
        await OpenAiCompatibleSynthesizer(cfg).synthesize(AssistantExecutionOutput(status="OK"))
    assert observed == [b"CONNECT"]


async def test_secret_redacted_from_diagnostics_and_reply() -> None:
    key = 'fixture-"quoted"-value'
    with pytest.raises(ValidationError) as caught:
        OpenAiCompatibleLlmConfig(
            enabled=True, api_key=SecretStr(key), endpoint_url="http://bad.invalid/" + key
        )
    assert key not in str(caught.value) and key not in str(json.loads(caught.value.json()))
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, api_key=SecretStr(key), endpoint_url=LOCAL, fallback_to_local=False
    )
    synth = OpenAiCompatibleSynthesizer(cfg, transport=httpx.MockTransport(lambda _: answer(key)))
    with pytest.raises(IntranetSynthesisError) as err:
        await synth.synthesize(AssistantExecutionOutput(status="OK"))
    assert key not in str(err.value)


@pytest.mark.parametrize("metric", [None, "unknown_metric", "east_region_revenue"])
async def test_new_sql_cannot_inherit_another_metric(tmp_path: Path, metric: str | None) -> None:
    runtime = WorkbenchRuntime(tmp_path / "k", hash_salt="offline-local")
    actor = principal("alice.east")
    request = AssistantQueryRequest(question="对比华东销售额及血缘")
    selected: dict[str, Any] = {}

    def model(req: httpx.Request) -> httpx.Response:
        prompt = json.loads(json.loads(req.content)["messages"][1]["content"])
        assert {row["domain"] for row in prompt["catalog"]} == {"sales"}
        assert all("customer_phone_raw" not in row["columns"] for row in prompt["catalog"])
        table = next(
            row["table"]
            for row in prompt["catalog"]
            if row["table"] != "derived.sales_orders_masked" and row["metrics"]
        )
        selected["table"] = table
        return model_reply(
            {
                "candidate_sql": "SELECT SUM(amunt) FROM " + table,
                "metric_code": metric,
                "rag_query": "现行规定",
            }
        )

    try:
        planner = OpenAiCompatibleQueryPlanner(
            OpenAiCompatibleLlmConfig(enabled=True, planner_enabled=True, endpoint_url=LOCAL),
            transport=httpx.MockTransport(model),
        )
        data = Mock(spec=DataMcpClient)
        port = _QueryTools(
            Mock(spec=DualMcpFanOutCoordinator),
            data,
            runtime.uow,
            actor,
            request,
            "stage6_routing",
            planner,
        )
        plan = route_intent(actor, request, port.routing_catalog())
        assert plan.metric_code == "east_region_revenue" and plan.governing_document_id
        current = await port.prepare(plan)
        assert (
            current.metric_code is current.metric_domain_id is current.governing_document_id is None
        )
        assert (
            current.asset_id
            and current.asset_id != plan.asset_id
            and current.lineage_asset_id == current.asset_id
        )
        assert port.target_table == selected["table"]
        data.describe_asset_schema = AsyncMock(return_value=Mock(asset=None, bindings=()))
        await port.schema(current)
        data.describe_asset_schema.assert_awaited_once_with(
            port.p, port.trace, asset_id=current.asset_id
        )
    finally:
        runtime.warehouse.close()


@pytest.mark.parametrize(
    "change",
    [
        "broaden_acl",
        "lower_clearance",
        "wrong_domain",
        "duplicate",
        "traversal",
        "linked_file",
        "linked_manifest",
        "malformed",
    ],
)
def test_reuse_rejects_invalid_publication(tmp_path: Path, change: str) -> None:
    root = tmp_path / "library"
    materialize_corpus(root)
    path = root / ".atlasrag-mcp.json"
    manifest = json.loads(path.read_bytes())
    entry = next(d for d in manifest["documents"] if d["acl_principals"] == ["governance-admin"])
    file = root / entry["path"]
    if change == "broaden_acl":
        entry["acl_principals"].append("sales-reader")
    elif change == "lower_clearance":
        entry["classification"] = "INTERNAL"
    elif change == "wrong_domain":
        entry["domain_id"] = "another"
    elif change == "duplicate":
        manifest["documents"].append(entry)
    elif change == "traversal":
        entry["path"] = "../outside.txt"
    elif change == "linked_file":
        file.rename(tmp_path / "kept")
        file.symlink_to(tmp_path / "kept")
    elif change == "linked_manifest":
        os.link(path, tmp_path / "kept")
    path.write_bytes(b"{}" if change == "malformed" else json.dumps(manifest).encode())
    before = path.read_bytes()
    with pytest.raises(ValueError, match="invalid knowledge manifest"):
        materialize_corpus(root, reuse_manifest=True)
    assert before == path.read_bytes()


def test_shared_signer_required_and_separate() -> None:
    config = WorkbenchConfig(rag_mcp_url="http://127.0.0.1:9922/mcp")
    local = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    with pytest.raises(PersistenceNotConfiguredError):
        create_control_plane_app(local, workbench_enabled=True, workbench_config=config)
    with pytest.raises(JwtAuthError):
        create_control_plane_app(
            local, workbench_enabled=True, workbench_config=config, rag_auth_config=local
        )
    with pytest.raises(ValidationError):
        WorkbenchConfig(rag_mcp_url="https://169.254.169.254/mcp")
    peer = JwtAuthService(JwtAuthConfig(signing_secret=secrets.token_hex(32)))
    control = JwtAuthService(local)
    actor = principal("alice.east")
    with pytest.raises(JwtAuthError):
        control.verify_user_bearer_token("Bearer " + peer.issue_user_token(actor).access_token)
    bundle = peer.mint_internal_mcp_token(
        principal=actor, target_audience=McpTargetAudience.DATA_MCP, trace_id="offline_audit"
    )
    with pytest.raises(JwtAuthError):
        control.verify_internal_mcp_token(
            "Bearer " + bundle.access_token, expected_audience=McpTargetAudience.DATA_MCP
        )


async def test_runtime_metadata_headers_and_scope() -> None:
    auth = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    app = create_control_plane_app(
        auth,
        llm_config=OpenAiCompatibleLlmConfig(
            enabled=True, endpoint_url=LOCAL, api_key=SecretStr("offline-private-key")
        ),
    )
    token = JwtAuthService(auth).issue_user_token(principal("alice.east")).access_token
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        for headers, code in (({}, 401), ({"Authorization": "Bearer " + token}, 200)):
            r = await client.get("/api/v1/assistant/runtime", headers=headers)
            assert (
                r.status_code == code
                and r.headers["Cache-Control"] == "no-store"
                and r.headers["X-Content-Type-Options"] == "nosniff"
            )
            if code == 200:
                assert set(r.json()) == {
                    "rag_mode",
                    "llm_enabled",
                    "llm_model",
                    "llm_planner_enabled",
                }
                assert LOCAL not in r.text and "offline-private-key" not in r.text


async def test_explicit_rag_signer_is_used_by_token_endpoint() -> None:
    control = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    rag = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    app = create_control_plane_app(control, rag_auth_config=rag)
    token = JwtAuthService(control).issue_user_token(principal("alice.east")).access_token
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        cases: tuple[tuple[InternalMcpAudienceLiteral, JwtAuthConfig, JwtAuthConfig], ...] = (
            (McpTargetAudience.RAG_MCP, rag, control),
            (McpTargetAudience.DATA_MCP, control, rag),
        )
        for audience, signer, other in cases:
            r = await client.post(
                "/api/auth/internal-mcp-token",
                headers={"Authorization": "Bearer " + token},
                json={"target_audience": audience.value, "trace_id": "offline_signer"},
            )
            assert r.status_code == 200
            bearer = "Bearer " + r.json()["access_token"]
            grant = JwtAuthService(signer).verify_internal_mcp_token(
                bearer, expected_audience=audience
            )
            assert grant.principal.principal_id == "alice.east"
            with pytest.raises(JwtAuthError):
                JwtAuthService(other).verify_internal_mcp_token(bearer, expected_audience=audience)
