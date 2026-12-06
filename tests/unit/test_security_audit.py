"""Offline regression checks for JWT and classified column governance boundaries."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    JwtAuthConfig,
    JwtAuthError,
    JwtAuthService,
)
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    ColumnMaskingRule,
    MaskingStrategy,
    McpTargetAudience,
)
from tests.unit.test_governance_api import AUTH, BASE, headers
from tests.unit.test_repositories_uow import asset, binding, domain, snapshot


def test_example_jwt_configuration_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    example = Path(__file__).resolve().parents[2] / "deploy/.env.example"
    value = next(
        line.partition("=")[2]
        for line in example.read_text().splitlines()
        if line.startswith("ATLAS_JWT_SECRET=")
    )
    monkeypatch.setenv("ATLAS_JWT_SECRET", value)
    with pytest.raises(JwtAuthError) as denied:
        JwtAuthConfig.from_env()
    assert denied.value.status_code == 503
    assert denied.value.reason_code == AuthErrorReason.AUTH_MISCONFIGURED


@pytest.mark.parametrize("ttl", [300, 301])
def test_verified_mcp_claims_obey_lifetime_ceiling(ttl: int) -> None:
    # Exercise authorization of already verified claims, independent of the issuer's own cap.
    now = int(datetime.now(UTC).timestamp())
    audience = McpTargetAudience.DATA_MCP
    claims = {
        "iat": now,
        "exp": now + ttl,
        "iss": AUTH.issuer,
        "jti": "fixture",
        "sub": "reader",
        "aud": audience.value,
        "token_use": "internal_mcp",
        "trace_id": "trace_fixture",
        "mcp_session_id": "mcp_trace_fixture",
        "principal_id": "reader",
        "authorized_domains": ["finance"],
        "clearance": "INTERNAL",
    }
    service = JwtAuthService(AUTH)
    with patch.object(service, "_decode_and_verify_signature", return_value=claims):
        if ttl == 300:
            assert (
                service.verify_internal_mcp_token(
                    "Bearer fixture", expected_audience=McpTargetAudience.DATA_MCP
                ).audience
                == audience
            )
        else:
            with pytest.raises(JwtAuthError) as denied:
                service.verify_internal_mcp_token(
                    "Bearer fixture", expected_audience=McpTargetAudience.DATA_MCP
                )
            assert denied.value.status_code == 403


def test_mixed_classification_asset_reads_writes_and_replay() -> None:
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with factory() as setup:
        setup.domains.create(domain("finance"))
        setup.commit()
    base = asset(domain_id="finance")
    protected = ColumnMaskingRule(
        column_name="restricted_field",
        data_type="text",
        is_sensitive=True,
        classification=ClearanceLevel.RESTRICTED,
        masking_strategy=MaskingStrategy.REDACT_NULL,
    )
    original = base.model_copy(update={"schema_columns": (*base.schema_columns, protected)})
    with TestClient(create_control_plane_app(AUTH, factory)) as client:
        full = headers(client, domains=("finance",))
        reduced = headers(client, domains=("finance",), level="INTERNAL")
        traced = {"X-Trace-Id": "mixed_column_trace"}
        path = BASE + "/assets/orders"
        client.put(
            path, headers={**full, **traced}, json=original.model_dump(mode="json")
        ).raise_for_status()
        visible = base.model_dump(mode="json")
        assert client.get(path, headers=reduced).json() == visible
        assert client.get(BASE + "/assets", headers=reduced).json() == [visible]
        assert client.get(BASE + "/assets/search?q=orders", headers=reduced).json() == [visible]
        assert client.get(path, headers=full).json() == original.model_dump(mode="json")
        for method, url, body, extra in (
            ("PUT", path, visible, {}),
            ("PUT", path, original.model_dump(mode="json"), traced),
            (
                "PUT",
                BASE + "/bindings/orders-binding",
                {**binding().model_dump(mode="json"), "domain_id": "finance"},
                {},
            ),
            (
                "POST",
                BASE + "/quality",
                {**snapshot().model_dump(mode="json"), "domain_id": "finance"},
                {},
            ),
        ):
            response = client.request(method, url, headers={**reduced, **extra}, json=body)
            assert response.status_code == 403
            assert response.json()["reason_code"] == "AUTHORIZATION_DENIED"
    with factory() as verify:
        assert verify.data_assets.get_by_id("orders") == original
        assert verify.domains.get_domain_epochs(("finance",)) == {"finance": 2}
        assert len(verify.audit_traces.list_recent()) == 1
