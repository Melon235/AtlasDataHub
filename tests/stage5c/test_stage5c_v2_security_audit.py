"""Session and authorization invariants verified with local clocks, transports and fixtures."""

import subprocess
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from secrets import token_hex
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthError, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.memory import InMemoryControlPlaneUnitOfWork
from services.workbench import accounts
from services.workbench.runtime import WorkbenchRuntime


@pytest.fixture
def runtime(tmp_path: Path) -> WorkbenchRuntime:
    return WorkbenchRuntime(tmp_path, hash_salt=token_hex(32))


@pytest.fixture
def auth() -> JwtAuthService:
    return JwtAuthService(JwtAuthConfig(signing_secret=token_hex(32)))


def bearer(
    directory: accounts.AccountDirectory, auth: JwtAuthService, runtime: WorkbenchRuntime, name: str
) -> str:
    token = directory.login("127.0.0.1", name, "fixture-" + name, auth, runtime.uow)
    return "Bearer " + token.access_token


def test_failed_auth_work_is_bounded_before_audit(
    runtime: WorkbenchRuntime, auth: JwtAuthService, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = accounts.AccountDirectory()
    monkeypatch.setattr(accounts, "_FAILURE_BUDGET", 2)
    factory = Mock(side_effect=PersistenceError)
    for peer in ("peer-a", "peer-b"):
        with pytest.raises(PersistenceError):
            directory.login(peer, "alice.east", "invalid", auth, factory)
    with pytest.raises(accounts.LoginDenied) as error:
        directory.login("peer-c", "alice.east", "invalid", auth, factory)
    assert error.value.limited and factory.call_count == 2
    assert bearer(directory, auth, runtime, "alice.west")


def test_rollback_of_wall_clock_cannot_revive_session(
    runtime: WorkbenchRuntime, auth: JwtAuthService, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = accounts.AccountDirectory()
    reader = bearer(directory, auth, runtime, "alice.east")
    admin = bearer(directory, auth, runtime, "admin.gov")
    _, _, issued_at, _ = auth.verify_user_session(reader)
    clock = SimpleNamespace(time=lambda: issued_at - 30, monotonic=time.monotonic, sleep=Mock())
    monkeypatch.setattr(accounts, "time", clock)
    assert directory.revoke(admin, auth, "alice.east", runtime.uow) >= issued_at
    with pytest.raises(JwtAuthError) as invalid:
        auth.verify_user_bearer_token(reader, directory.is_revoked)
    assert invalid.value.status_code == 401
    with pytest.raises(JwtAuthError) as unavailable:
        bearer(directory, auth, runtime, "alice.east")
    assert unavailable.value.status_code == 503
    clock.sleep.assert_not_called()


def test_logout_audit_failure_still_retires_only_surrendered_session(
    runtime: WorkbenchRuntime, auth: JwtAuthService, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = accounts.AccountDirectory()
    monkeypatch.setattr(accounts, "_SESSION_LIMIT", 2)
    first = bearer(directory, auth, runtime, "admin.gov")
    second = bearer(directory, auth, runtime, "admin.gov")
    with pytest.raises(accounts.LoginDenied):
        bearer(directory, auth, runtime, "admin.gov")
    with pytest.raises(PersistenceError):
        directory.logout(first, auth, Mock(side_effect=PersistenceError))
    with pytest.raises(JwtAuthError):
        auth.verify_user_bearer_token(first, directory.is_revoked)
    assert auth.verify_user_bearer_token(second, directory.is_revoked).principal_id == "admin.gov"
    assert bearer(directory, auth, runtime, "admin.gov")


def test_slow_revocation_does_not_hold_verifier_lock(
    runtime: WorkbenchRuntime, auth: JwtAuthService, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = accounts.AccountDirectory()
    admin = bearer(directory, auth, runtime, "admin.gov")
    reader = bearer(directory, auth, runtime, "alice.east")
    entered, release = Event(), Event()
    commit = InMemoryControlPlaneUnitOfWork.commit

    def paused(uow: InMemoryControlPlaneUnitOfWork) -> None:
        entered.set()
        assert release.wait(5)
        commit(uow)

    monkeypatch.setattr(InMemoryControlPlaneUnitOfWork, "commit", paused)
    with ThreadPoolExecutor(max_workers=2) as workers:
        changing = workers.submit(directory.revoke, admin, auth, "alice.east", runtime.uow)
        try:
            assert entered.wait(3)
            checked = workers.submit(auth.verify_user_bearer_token, admin, directory.is_revoked)
            assert checked.result(timeout=2).principal_id == "admin.gov"
            with pytest.raises(JwtAuthError) as pending:
                auth.verify_user_bearer_token(reader, directory.is_revoked)
            assert pending.value.status_code == 503
        finally:
            release.set()
        changing.result(timeout=3)
    directory.revoke(admin, auth, "admin.gov", runtime.uow)
    with pytest.raises(JwtAuthError):
        auth.verify_user_bearer_token(admin, directory.is_revoked)


async def test_browser_session_cannot_export_independent_mcp_credentials(
    runtime: WorkbenchRuntime, auth: JwtAuthService
) -> None:
    directory = accounts.AccountDirectory()
    app = create_control_plane_app(
        auth.config, runtime.uow, workbench_enabled=True, workbench_accounts=directory
    )
    signed = bearer(directory, auth, runtime, "admin.gov")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as c:
        headers = {"Authorization": signed}
        for audience in ("atlas-data-mcp", "atlas-rag-mcp"):
            response = await c.post(
                "/api/auth/internal-mcp-token",
                headers=headers,
                json={"target_audience": audience, "trace_id": "trace_internal"},
            )
            assert response.status_code == 403 and "access_token" not in response.json()
        assert (await c.post("/api/auth/logout", headers=headers)).status_code == 204
        for method, path in (
            ("GET", "/api/auth/me"),
            ("GET", "/api/v1/assets"),
            ("GET", "/api/v1/admin/accounts"),
            ("POST", "/api/auth/internal-mcp-token"),
            ("POST", "/api/workbench/pipelines/stage"),
            ("POST", "/api/v1/assistant/query"),
        ):
            assert (await c.request(method, path, headers=headers)).status_code == 401


async def test_governance_writes_authorize_before_body(
    runtime: WorkbenchRuntime, auth: JwtAuthService
) -> None:
    directory = accounts.AccountDirectory()
    app = create_control_plane_app(
        auth.config, runtime.uow, workbench_enabled=True, workbench_accounts=directory
    )
    reader = bearer(directory, auth, runtime, "alice.west")
    admin = bearer(directory, auth, runtime, "admin.gov")

    async def unread() -> AsyncIterator[bytes]:
        pytest.fail("body read before access/length check")
        yield b""

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as c:
        for method, path in (
            ("POST", "/api/v1/swaps/shadow"),
            ("PUT", "/api/v1/assets/example"),
            ("POST", "/api/v1/quality"),
        ):
            for signed, status in ((reader, 403), (admin, 413)):
                response = await c.request(
                    method,
                    path,
                    content=unread(),
                    headers={
                        "Authorization": signed,
                        "Content-Length": "999999999",
                        "Content-Type": "application/json",
                    },
                )
                assert response.status_code == status


def test_logout_survives_view_reset_and_waits_for_receipt() -> None:
    script = Path(__file__).resolve().parents[2] / "services/workbench/static/app.js"
    # Run the actual client handler with a deferred local fetch and inert document.
    harness = r"""
const assert = require("node:assert/strict"), fs = require("node:fs"), vm=require("node:vm");
const stub={content:{cloneNode:()=>({})},replaceChildren(){},addEventListener(){}};
const context={AbortController,window:{addEventListener(){}},document:{getElementById:()=>stub},
    history:{replaceState(){}},setInterval(){},assert};
const check = `
(async () => {
    token = "fixture";
    let received;
    globalThis.fetch = (url, options) => {
        assert.equal(url,"/api/auth/logout");
        assert.equal(options.keepalive,true);
        assert.equal(options.headers.Authorization,"Bearer fixture");
        assert.equal(options.signal,undefined);
        return new Promise(resolve=>{received=resolve;});
    };
    const pending=logout();
    resetView();
    assert.equal(token,"fixture");
    received({status:503});
    await assert.rejects(pending);
    assert.equal(token,"fixture");
    const retry=logout();
    received({status:204,arrayBuffer:async()=>{}});
    await retry;
    assert.equal(token,"");
    assert.equal(session,null);
})()`;
vm.runInNewContext(fs.readFileSync(process.argv[1],"utf8")+"\n"+check,context)
    .catch(error=>{console.error(error);process.exitCode=1;});
"""
    subprocess.run(["node", "-e", harness, str(script)], check=True, timeout=5)
