"""Offline HTTP acceptance for governance and its persistence boundary."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from httpx2 import Response

from scripts.check_import_boundaries import check_repository
from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import ClearanceLevel, FrozenContractModel
from tests.unit.test_repositories_uow import asset, binding, domain, metric, policy, snapshot

BASE = "/api/v1"
AUTH = JwtAuthConfig(
    signing_secret="offline-governance-test-secret-0123456789", demo_mode_enabled=True
)


@pytest.fixture
def client() -> Iterator[TestClient]:
    store = InMemoryControlPlaneStore()
    with TestClient(
        create_control_plane_app(AUTH, lambda: InMemoryControlPlaneUnitOfWork(store))
    ) as c:
        yield c


def headers(
    c: TestClient,
    role: str = "admin",
    domains: tuple[str, ...] = ("finance", "hr"),
    level: str = "RESTRICTED",
    owner: str = "operator",
) -> dict[str, str]:
    response = c.post(
        "/api/auth/demo-token",
        json={
            "roles": [role],
            "principal_id": owner,
            "authorized_domains": domains,
            "clearance": level,
        },
    )
    assert response.status_code == 200
    return {"Authorization": "Bearer " + response.json()["access_token"]}


def failure(response: Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.json()["reason_code"] == code


def test_no_identity_or_wrong_audience(client: TestClient) -> None:
    for h in ({}, {"Authorization": "Bearer invalid"}):
        failure(client.get(BASE + "/domains", headers=h), 401, "UNAUTHENTICATED")
    token = client.post(
        "/api/auth/internal-mcp-token",
        headers=headers(client),
        json={"target_audience": "atlas-data-mcp", "trace_id": "trace_governance"},
    ).json()["access_token"]
    failure(
        client.get(BASE + "/domains", headers={"Authorization": "Bearer " + token}),
        403,
        "AUTHORIZATION_DENIED",
    )


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("PUT", "domains/sales", domain()),
        ("PUT", "assets/orders", asset()),
        ("PUT", "metrics/m1", metric()),
        ("PUT", "policies/p1", policy()),
        ("PUT", "bindings/orders-binding", binding()),
        ("POST", "quality", snapshot()),
    ],
)
def test_all_writes_require_role(
    client: TestClient, method: str, path: str, body: FrozenContractModel
) -> None:
    failure(
        client.request(
            method,
            BASE + "/" + path,
            headers=headers(client, "analyst", ("sales",)),
            json=body.model_dump(mode="json"),
        ),
        403,
        "AUTHORIZATION_DENIED",
    )


@pytest.mark.parametrize("writer", ["admin", "data_steward"])
def test_governance_round_trip(client: TestClient, writer: str) -> None:
    h = headers(client, writer)
    reader = headers(client, "analyst", ("finance",), "INTERNAL", "reader")
    admin = headers(client)
    for key in ("finance", "hr"):
        response = client.put(
            BASE + "/domains/" + key, headers=h, json=domain(key).model_dump(mode="json")
        )
        assert response.status_code == 200 and response.json()["entity"]["domain_epoch"] == 1
    for a in (
        asset(domain_id="finance"),
        asset("private", "finance", level=ClearanceLevel.RESTRICTED),
        asset("staff", "hr"),
    ):
        assert (
            client.put(
                BASE + "/assets/" + a.asset_id, headers=h, json=a.model_dump(mode="json")
            ).status_code
            == 200
        )
    b = {**binding().model_dump(mode="json"), "domain_id": "finance"}
    m = {**metric().model_dump(mode="json"), "domain_id": "finance"}
    p = {
        **policy().model_dump(mode="json"),
        "domain_id": "finance",
        "principal_match": "role:analyst",
    }
    snap = {**snapshot().model_dump(mode="json"), "domain_id": "finance"}
    for path, body in (("bindings/orders-binding", b), ("metrics/m1", m), ("policies/p1", p)):
        assert client.put(f"{BASE}/{path}", headers=h, json=body).status_code == 200
    assert client.post(BASE + "/quality", headers=h, json=snap).status_code == 200
    assert client.get(BASE + "/quality/orders/latest", headers=reader).json() == snap
    assert client.get(BASE + "/quality/orders", headers=reader).json() == [snap]
    assert client.get(BASE + "/metrics/finance/revenue", headers=reader).json() == m
    assert client.get(BASE + "/metrics", headers=reader).json() == [m]
    assert client.get(BASE + "/bindings", headers=reader).json() == [b]
    assert client.get(BASE + "/policies", headers=reader).json() == [p]
    assert client.get(BASE + "/policies", headers=headers(client, "other")).json() == []
    assert client.get(BASE + "/policies", headers=admin).json() == [p]
    assert [d["domain_id"] for d in client.get(BASE + "/domains", headers=reader).json()] == [
        "finance"
    ]
    for path in ("assets?requested_max_clearance=RESTRICTED", "assets/search?q=OrDeRs"):
        assert [a["asset_id"] for a in client.get(BASE + "/" + path, headers=reader).json()] == [
            "orders"
        ]
    for path in (
        "assets?requested_domains=hr",
        "assets?requested_domains=",
        "assets/private",
        "assets/staff",
        "assets/unknown",
        "bindings?asset_id=private",
        "quality/staff/latest",
    ):
        failure(client.get(BASE + "/" + path, headers=reader), 403, "AUTHORIZATION_DENIED")
    failure(
        client.put(BASE + "/metrics/m2", headers=h, json={**m, "metric_id": "m2"}),
        409,
        "ENTITY_CONFLICT",
    )
    failure(client.post(BASE + "/quality", headers=h, json=snap), 409, "ENTITY_CONFLICT")
    failure(
        client.put(BASE + "/assets/wrong", headers=h, json=asset().model_dump(mode="json")),
        400,
        "INVALID_SCOPE",
    )
    moved = asset(domain_id="hr").model_dump(mode="json")
    hr = headers(client, "data_steward", ("hr",), "INTERNAL", "hr-writer")
    failure(
        client.put(BASE + "/assets/orders", headers=hr, json=moved), 403, "AUTHORIZATION_DENIED"
    )
    low = headers(client, "admin", ("finance",), "INTERNAL")
    failure(
        client.put(
            BASE + "/assets/private",
            headers=low,
            json=asset("private", "finance").model_dump(mode="json"),
        ),
        403,
        "AUTHORIZATION_DENIED",
    )
    before = client.get(BASE + "/domains/epochs", headers=h).json()
    response = client.put(
        BASE + "/assets/orders", headers={**h, "X-Trace-Id": "asset_move_001"}, json=moved
    )
    assert response.json() == {"entity": moved, "trace_id": "asset_move_001"}
    assert client.get(BASE + "/domains/epochs", headers=h).json() == {
        k: v + 1 for k, v in before.items()
    }
    record = client.get(BASE + "/audit/asset_move_001", headers=h).json()
    assert record["principal_id"] == "operator" and record["effective_domains"] == ["finance", "hr"]
    assert record["web_invoked"] is False and record["mcp_session_id"] == "mcp_asset_move_001"
    for restricted in (reader, headers(client, "admin", ("hr",))):
        failure(
            client.get(BASE + "/audit/asset_move_001", headers=restricted),
            403,
            "AUTHORIZATION_DENIED",
        )
    assert client.get(BASE + "/audit", headers=reader).json() == []
    assert client.get(BASE + "/audit?limit=1", headers=admin).json() == [record]
    assert client.get(BASE + "/quality/orders", headers=hr).json() == []
    failure(client.get(BASE + "/quality/orders/latest", headers=hr), 404, "ENTITY_NOT_FOUND")
    assert client.get(BASE + "/bindings?asset_id=orders", headers=hr).json()[0]["domain_id"] == "hr"
    before = client.get(BASE + "/domains/epochs", headers=h).json()
    response = client.put(
        BASE + "/assets/orders",
        headers={**h, "X-Trace-Id": "asset_move_001"},
        json=asset(domain_id="finance").model_dump(mode="json"),
    )
    failure(response, 409, "IDEMPOTENCY_CONFLICT")
    assert client.get(BASE + "/assets/orders", headers=h).json() == moved
    assert client.get(BASE + "/domains/epochs", headers=h).json() == before


def test_missing_epoch_trace_validation_and_lazy_configuration(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = headers(client)
    failure(client.get(BASE + "/domains/epochs", headers=h), 503, "INFRASTRUCTURE_OR_EPOCH_FAILURE")
    failure(client.get(BASE + "/assets", headers=h), 503, "INFRASTRUCTURE_OR_EPOCH_FAILURE")
    failure(
        client.put(
            BASE + "/domains/finance",
            headers={**h, "X-Trace-Id": "bad!"},
            json=domain("finance").model_dump(mode="json"),
        ),
        400,
        "INVALID_SCOPE",
    )
    monkeypatch.delenv("CONTROL_PLANE_POSTGRES_DSN", raising=False)
    with TestClient(create_control_plane_app(AUTH)) as default:
        assert default.get("/healthz").status_code == 200
        failure(default.get(BASE + "/domains", headers=h), 503, "PERSISTENCE_UNCONFIGURED")


@pytest.mark.parametrize("module", ["fastapi", "psycopg"])
def test_governance_service_import_gate(tmp_path: Path, module: str) -> None:
    folder = tmp_path / "services/control_plane/services"
    folder.mkdir(parents=True)
    (folder / "example.py").write_text(f"import {module}\n")
    violations = check_repository(tmp_path)
    assert len(violations) == 1 and module in violations[0].message


@pytest.mark.parametrize("driver_fails", [False, True])
def test_default_connection_is_lazy_closed_and_errors_are_sanitized(
    monkeypatch: pytest.MonkeyPatch, driver_fails: bool
) -> None:
    from unittest.mock import patch

    import psycopg

    from tests.unit.test_repositories_uow import FakeConnection

    class Connection(FakeConnection):
        dbname = "control_plane"
        closed = False

        def close(self) -> None:
            self.closed = True

    conn = Connection()
    monkeypatch.setenv("CONTROL_PLANE_POSTGRES_DSN", "dbname=offline_fixture")
    with patch("services.control_plane.main.psycopg.connect", return_value=conn) as connect:
        with TestClient(create_control_plane_app(AUTH)) as c:
            h = headers(c, domains=("finance",))
            assert c.get("/healthz").status_code == 200
            failure(c.get(BASE + "/domains"), 401, "UNAUTHENTICATED")
            connect.assert_not_called()
            if driver_fails:
                conn.failure = psycopg.OperationalError("sensitive driver details")
            else:
                conn.results.append([{"domain_id": "finance", "domain_epoch": 2}])
            response = c.get(BASE + "/domains/epochs", headers=h)
            if driver_fails:
                failure(response, 503, "PERSISTENCE_FAILURE")
                assert "sensitive" not in response.text
            else:
                assert response.json() == {"finance": 2}
            connect.assert_called_once_with(
                "dbname=offline_fixture", autocommit=False, connect_timeout=5
            )
            assert conn.closed and conn.rollbacks == 1 and conn.commits == 0
