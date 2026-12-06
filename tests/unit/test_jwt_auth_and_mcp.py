"""Unit tests for Fail-Closed JWT authentication (`AUTH-01`~`AUTH-04`) and FastMCP Streamable HTTP."""

import base64
import json
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    DemoTokenRequest,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
)
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import ClearanceLevel, McpTargetAudience
from services.data_mcp.server import create_data_mcp_app, get_verified_mcp_context

TEST_SECRET = "stage0b_unit_test_signing_secret_32bytes_min!"
ALT_SECRET = "completely_different_32_byte_signing_secret!!"


def _b64url(data: dict[str, object]) -> str:
    raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _forge_alg_none_token(claims: dict[str, object]) -> str:
    header = _b64url({"alg": "none", "typ": "JWT"})
    payload = _b64url(claims)
    return f"{header}.{payload}."


def test_auth_01_weak_or_missing_secret_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="32 UTF-8 bytes"):
        JwtAuthConfig(signing_secret="short_secret")

    monkeypatch.setenv("ATLAS_JWT_SECRET", "too_short")
    with pytest.raises(JwtAuthError) as exc_info:
        JwtAuthConfig.from_env()
    assert exc_info.value.status_code == 503
    assert exc_info.value.reason_code == AuthErrorReason.AUTH_MISCONFIGURED


def test_auth_01_missing_expired_tampered_and_alg_none_rejected() -> None:
    config = JwtAuthConfig(signing_secret=TEST_SECRET, demo_mode_enabled=True)
    cp_app = create_control_plane_app(config)
    mcp_app = create_data_mcp_app(config)

    auth_service = JwtAuthService(config)
    past = datetime.now(UTC) - timedelta(hours=2)
    expired_user_token = auth_service.issue_demo_token(DemoTokenRequest(), now=past).access_token

    wrong_secret_service = JwtAuthService(
        JwtAuthConfig(signing_secret=ALT_SECRET, demo_mode_enabled=True)
    )
    forged_sig_token = wrong_secret_service.issue_demo_token(DemoTokenRequest()).access_token

    alg_none_token = _forge_alg_none_token(
        {
            "iss": "atlas-control-plane",
            "aud": "atlas-data-mcp",
            "sub": "attacker@atlas.local",
            "jti": "jti_1",
            "iat": int(datetime.now(UTC).timestamp()),
            "nbf": int(datetime.now(UTC).timestamp()),
            "exp": int((datetime.now(UTC) + timedelta(minutes=5)).timestamp()),
            "token_use": "internal_mcp",
            "trace_id": "trace_attack_001",
            "mcp_session_id": "mcp_trace_attack_001",
            "principal_id": "attacker",
            "authorized_domains": ["finance"],
            "clearance": "RESTRICTED",
        }
    )

    with TestClient(cp_app) as cp_client:
        assert cp_client.get("/healthz").status_code == 200
        assert cp_client.get("/api/auth/me").status_code == 401
        assert (
            cp_client.get("/api/auth/me", headers={"Authorization": "Basic abc"}).status_code == 401
        )
        assert (
            cp_client.get("/api/auth/me", headers={"Authorization": "Bearer "}).status_code == 401
        )
        assert (
            cp_client.get(
                "/api/auth/me",
                headers={"Authorization": f"Bearer {expired_user_token}"},
            ).status_code
            == 401
        )
        assert (
            cp_client.get(
                "/api/auth/me",
                headers={"Authorization": f"Bearer {forged_sig_token}"},
            ).status_code
            == 401
        )

    with TestClient(mcp_app, base_url="http://localhost:8101") as mcp_client:
        assert mcp_client.get("/healthz").status_code == 200

        no_header_resp = mcp_client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
        assert no_header_resp.status_code == 401
        assert no_header_resp.json()["reason_code"] == "UNAUTHENTICATED"

        alg_none_resp = mcp_client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {alg_none_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
        )
        assert alg_none_resp.status_code == 401
        assert alg_none_resp.json()["reason_code"] == "UNAUTHENTICATED"


def test_auth_02_audience_and_token_use_confusion_blocked() -> None:
    config = JwtAuthConfig(signing_secret=TEST_SECRET, demo_mode_enabled=True)
    cp_app = create_control_plane_app(config)
    mcp_app = create_data_mcp_app(config)

    with (
        TestClient(cp_app) as cp_client,
        TestClient(mcp_app, base_url="http://localhost:8101") as mcp_client,
    ):
        demo_resp = cp_client.post("/api/auth/demo-token")
        assert demo_resp.status_code == 200
        user_token = demo_resp.json()["access_token"]

        # 1. User access token (`aud=atlas-control-plane`) MUST be rejected by `data_mcp`
        confused_resp = mcp_client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {user_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
        )
        assert confused_resp.status_code == 403
        assert confused_resp.json()["reason_code"] == "AUTHORIZATION_DENIED"

        # 2. Internal token minted for `atlas-rag-mcp` MUST be rejected by `atlas-data-mcp`
        rag_token_resp = cp_client.post(
            "/api/auth/internal-mcp-token",
            headers={"Authorization": f"Bearer {user_token}"},
            json={"target_audience": "atlas-rag-mcp", "trace_id": "trace_rag_only_01"},
        )
        assert rag_token_resp.status_code == 200
        rag_internal_token = rag_token_resp.json()["access_token"]

        wrong_mcp_resp = mcp_client.post(
            "/mcp",
            headers={"Authorization": f"Bearer {rag_internal_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
        )
        assert wrong_mcp_resp.status_code == 403
        assert wrong_mcp_resp.json()["reason_code"] == "AUTHORIZATION_DENIED"

        # 3. Internal MCP token MUST be rejected by Control Plane user endpoints
        data_token_resp = cp_client.post(
            "/api/auth/internal-mcp-token",
            headers={"Authorization": f"Bearer {user_token}"},
            json={"target_audience": "atlas-data-mcp", "trace_id": "trace_data_01"},
        )
        data_internal_token = data_token_resp.json()["access_token"]

        reverse_confused_resp = cp_client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {data_internal_token}"},
        )
        assert reverse_confused_resp.status_code == 403
        assert reverse_confused_resp.json()["reason_code"] == "AUTHORIZATION_DENIED"


def test_auth_03_demo_disabled_and_empty_domains_fail_closed() -> None:
    prod_config = JwtAuthConfig(signing_secret=TEST_SECRET, demo_mode_enabled=False)
    cp_app = create_control_plane_app(prod_config)

    with TestClient(cp_app) as cp_client:
        resp = cp_client.post("/api/auth/demo-token")
        assert resp.status_code == 403
        assert resp.json()["reason_code"] == "DEMO_AUTH_DISABLED"

    # Signed token with empty authorized_domains must still be denied at verification
    now = datetime.now(UTC)
    empty_domains_token = jwt.encode(
        {
            "iss": "atlas-control-plane",
            "aud": McpTargetAudience.DATA_MCP.value,
            "sub": "empty@atlas.local",
            "jti": "jti_empty",
            "iat": int(now.timestamp()),
            "nbf": int(now.timestamp()),
            "exp": int((now + timedelta(seconds=60)).timestamp()),
            "token_use": "internal_mcp",
            "trace_id": "trace_empty_dom1",
            "mcp_session_id": "mcp_trace_empty_dom1",
            "principal_id": "empty_user",
            "authorized_domains": [],
            "clearance": ClearanceLevel.INTERNAL.value,
        },
        TEST_SECRET,
        algorithm="HS256",
    )
    service = JwtAuthService(prod_config)
    with pytest.raises(JwtAuthError) as exc_info:
        service.verify_internal_mcp_token(
            f"Bearer {empty_domains_token}",
            expected_audience=McpTargetAudience.DATA_MCP,
        )
    assert exc_info.value.status_code == 403
    assert exc_info.value.reason_code == AuthErrorReason.AUTHORIZATION_DENIED


def test_auth_04_end_to_end_internal_jwt_to_fastmcp_streamable_http() -> None:
    # Direct tool context lookup outside verified request must Fail-Closed
    with pytest.raises(RuntimeError, match="Fail-Closed"):
        get_verified_mcp_context()

    config = JwtAuthConfig(signing_secret=TEST_SECRET, demo_mode_enabled=True)
    cp_app = create_control_plane_app(config)
    mcp_app = create_data_mcp_app(config)

    with (
        TestClient(cp_app) as cp_client,
        TestClient(mcp_app, base_url="http://localhost:8101") as mcp_client,
    ):
        demo_resp = cp_client.post(
            "/api/auth/demo-token",
            json={
                "principal_id": "analyst_chen",
                "subject": "chen@atlas.local",
                "roles": ["data_analyst"],
                "authorized_domains": ["finance", "supply_chain"],
                "clearance": "CONFIDENTIAL",
            },
        )
        assert demo_resp.status_code == 200
        user_token = demo_resp.json()["access_token"]

        me_resp = cp_client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {user_token}"},
        )
        assert me_resp.status_code == 200
        assert me_resp.json()["principal_id"] == "analyst_chen"

        mint_resp = cp_client.post(
            "/api/auth/internal-mcp-token",
            headers={"Authorization": f"Bearer {user_token}"},
            json={
                "target_audience": "atlas-data-mcp",
                "trace_id": "trace_stage0b_e2e_01",
                "ttl_seconds": 60,
            },
        )
        assert mint_resp.status_code == 200
        bundle = mint_resp.json()
        assert bundle["mcp_session_id"] == "mcp_trace_stage0b_e2e_01"
        assert bundle["expires_in"] == 60

        mcp_headers = {
            "Authorization": f"Bearer {bundle['access_token']}",
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }

        init_resp = mcp_client.post(
            "/mcp",
            headers=mcp_headers,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "atlas-control-plane-test", "version": "0.1.0"},
                },
            },
        )
        assert init_resp.status_code == 200

        call_resp = mcp_client.post(
            "/mcp",
            headers=mcp_headers,
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "inspect_authorized_scope",
                    "arguments": {},
                },
            },
        )
        assert call_resp.status_code == 200
        rpc_body = call_resp.json()
        assert rpc_body["result"]["isError"] is False
        tool_payload = json.loads(rpc_body["result"]["content"][0]["text"])
        assert tool_payload == {
            "status": "OK",
            "audience": "atlas-data-mcp",
            "principal_id": "analyst_chen",
            "authorized_domains": ["finance", "supply_chain"],
            "clearance": "CONFIDENTIAL",
            "trace_id": "trace_stage0b_e2e_01",
            "mcp_session_id": "mcp_trace_stage0b_e2e_01",
        }
