from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_hex

import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import Principal
from services.workbench.accounts import ACCOUNTS
from services.workbench.runtime import WorkbenchRuntime


@pytest.fixture
def host(tmp_path: Path) -> Iterator[tuple[TestClient, JwtAuthService]]:
    runtime = WorkbenchRuntime(tmp_path, hash_salt=token_hex(32))
    config = JwtAuthConfig(signing_secret=token_hex(32))
    app = create_control_plane_app(
        config, runtime.uow, workbench_enabled=True, workbench_stager=runtime
    )
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 1555)) as client:
        yield client, JwtAuthService(config)


def login(c: TestClient, name: str) -> dict[str, str]:
    result = c.post("/api/auth/login", json={"username": name, "password": "fixture-" + name})
    assert result.is_success
    expected = ["console", "workspace"] if name == "admin.gov" else ["workspace"]
    assert (
        result.json()["allowed_portals"] == expected
        and result.json()["default_portal"] == expected[0]
    )
    return {"Authorization": "Bearer " + result.json()["access_token"]}


def test_login_throttle_and_failure_audit(host: tuple[TestClient, JwtAuthService]) -> None:
    c, _ = host
    for i in range(6):
        response = c.post(
            "/api/auth/login", json={"username": "alice.east", "password": "invalid-test-password"}
        )
        assert response.status_code == (401 if i < 4 else 429)
        assert response.json()["reason_code"] == ("LOGIN_FAILED" if i < 4 else "RATE_LIMITED")
    assert (
        c.post(
            "/api/auth/login", json={"username": "alice.east", "password": "fixture-alice.east"}
        ).status_code
        == 429
    )
    admin = login(c, "admin.gov")
    records = c.get("/api/v1/audit", headers=admin)
    assert "invalid-test-password" not in records.text
    assert sum(r["status_code"] == "LOGIN_FAILED" for r in records.json()) == 7
    assert login(c, "alice.west")


def test_logout_and_account_epoch_revocation(host: tuple[TestClient, JwtAuthService]) -> None:
    c, auth = host
    name = "alice.east"
    first, second, third = (login(c, name) for _ in range(3))
    admin = login(c, "admin.gov")
    assert c.post("/api/auth/logout", headers=first).is_success
    assert c.get("/api/auth/me", headers=first).status_code == 401
    p = Principal.model_validate(c.get("/api/auth/me", headers=second).json())
    floor = c.post("/api/v1/admin/accounts/alice.east/revoke", headers=admin).json()[
        "min_token_iat"
    ]
    simultaneous = auth.issue_user_token(p, now=datetime.fromtimestamp(floor, UTC))
    for old in (second, third, {"Authorization": "Bearer " + simultaneous.access_token}):
        assert c.get("/api/auth/me", headers=old).status_code == 401
    assert c.get("/api/v1/domains/epochs", headers=admin).json() == {
        "finance": 1,
        "hr": 1,
        "sales": 2,
        "supply_chain": 1,
        "risk_compliance": 1,
    }
    assert c.get("/api/auth/me", headers=login(c, name)).is_success
    rows = c.get("/api/v1/admin/accounts", headers=admin).json()
    assert {r["username"] for r in rows} == set(ACCOUNTS)
    assert all(
        set(r)
        == {
            "principal_id",
            "username",
            "display_name",
            "roles",
            "authorized_domains",
            "clearance",
            "allowed_portals",
            "min_token_iat",
            "is_active",
        }
        for r in rows
    )
    audit = c.get("/api/v1/audit", headers=admin).json()
    assert {"auth_login", "auth_logout", "account_token_revoked"} <= {r["action"] for r in audit}


@pytest.mark.parametrize("name", ["alice.east", "alice.west", "bob.finance", "carol.hr"])
def test_workspace_cannot_use_governance(
    host: tuple[TestClient, JwtAuthService], name: str
) -> None:
    c, _ = host
    reader = login(c, name)
    assert c.get("/api/v1/admin/accounts", headers=reader).status_code == 403
    assert c.get("/api/workbench/config", headers=reader).status_code == 403
    for url in (
        "/api/v1/admin/accounts/admin.gov/revoke",
        "/api/workbench/pipelines/stage",
        "/api/v1/knowledge/ingest",
        "/api/v1/swaps/shadow",
    ):
        assert c.post(url, headers=reader, json={}).status_code == 403


async def test_sales_accounts_share_table_but_never_cached_rows(tmp_path: Path) -> None:
    from services.data_mcp.execution import GovernedSqlExecutionEngine

    runtime = WorkbenchRuntime(tmp_path, hash_salt=token_hex(32))
    config = JwtAuthConfig(signing_secret=token_hex(32))
    app = create_control_plane_app(config, runtime.uow, workbench_enabled=True)
    engine = GovernedSqlExecutionEngine(runtime.uow, runtime.warehouse)
    sql = "SELECT SUM(amount) FROM derived.sales_orders_masked"
    with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 1818)) as c:
        for step, (name, expected, cache) in enumerate(
            (
                ("alice.east", 200, "MISS"),
                ("alice.west", 700, "MISS"),
                ("alice.east", 200, "HIT"),
                ("alice.west", 700, "HIT"),
            )
        ):
            caller = Principal.model_validate(c.get("/api/auth/me", headers=login(c, name)).json())
            outcome = await engine.execute(
                raw_sql=sql, principal=caller, trace_id=f"regional_{step}"
            )
            assert outcome.status == "OK" and outcome.cache_status == cache
            assert outcome.result is not None and outcome.result.rows == ((expected,),)
            assert (
                outcome.decision.compiled_sql
                and f"'{name.split('.')[1]}'" in outcome.decision.compiled_sql
            )


async def test_logged_out_inflight_answer_is_withheld(tmp_path: Path) -> None:
    import asyncio
    from unittest.mock import create_autospec

    import httpx

    from services.assistant.service import AssistantOrchestrationService
    from services.assistant.state import AssistantQueryResponse

    entered, release = asyncio.Event(), asyncio.Event()

    async def query(*args: object) -> AssistantQueryResponse:
        entered.set()
        await release.wait()
        return AssistantQueryResponse(
            status="OK",
            trace_id="inflight_reply",
            mcp_session_id="mcp_inflight_reply",
            answer_markdown="private-answer",
            synthesizer_mode="local",
            attempts=1,
            retry_budget=0,
            graph_trace=(),
        )

    assistant = create_autospec(AssistantOrchestrationService, instance=True)
    assistant.query.side_effect = query
    runtime = WorkbenchRuntime(tmp_path, hash_salt=token_hex(32))
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret=token_hex(32)),
        runtime.uow,
        workbench_enabled=True,
        assistant_service=assistant,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        issued = await client.post(
            "/api/auth/login", json={"username": "alice.east", "password": "fixture-alice.east"}
        )
        headers = {"Authorization": "Bearer " + issued.json()["access_token"]}
        async with asyncio.timeout(5):
            running = asyncio.create_task(
                client.post(
                    "/api/v1/assistant/query", headers=headers, json={"question": "华东销售额"}
                )
            )
            try:
                await entered.wait()
                assert (await client.post("/api/auth/logout", headers=headers)).status_code == 204
            finally:
                release.set()
            result = await running
        assert result.status_code == 401 and "private-answer" not in result.text


def test_revocation_failure_preserves_all_sessions_and_epochs(
    host: tuple[TestClient, JwtAuthService], monkeypatch: pytest.MonkeyPatch
) -> None:
    from services.control_plane.repositories.errors import PersistenceError
    from services.control_plane.repositories.memory import InMemoryControlPlaneUnitOfWork

    c, _ = host
    admin = login(c, "admin.gov")
    reader = login(c, "bob.finance")

    def reject_commit(self: InMemoryControlPlaneUnitOfWork) -> None:
        raise PersistenceError

    with monkeypatch.context() as patch:
        patch.setattr(InMemoryControlPlaneUnitOfWork, "commit", reject_commit)
        assert c.post("/api/v1/admin/accounts/bob.finance/revoke", headers=admin).status_code == 503
    assert c.get("/api/auth/me", headers=reader).is_success
    assert c.get("/api/v1/domains/epochs", headers=admin).json()["finance"] == 1
    assert all(
        row["min_token_iat"] == 0 for row in c.get("/api/v1/admin/accounts", headers=admin).json()
    )
