"""Offline tests use independent API/engine instances sharing only the configured adapters."""

import asyncio
import secrets
from collections import Counter
from typing import Any

import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import ConcurrentWriteConflictError
from services.control_plane.schemas.operations import AccountSessions
from services.control_plane.services.transactions import account_key
from services.data_mcp.execution import GovernedSqlExecutionEngine
from services.data_mcp.executor import BackpressureRejectedError, WarehouseQueryResult
from services.data_mcp.shared_cache import CacheUnavailable, RedisSqlCache
from tests.unit.test_data_mcp_concurrency import QUERY, Harness


class Commands:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.calls: Counter[str] = Counter()
        self.down = False
        self.contended = asyncio.Event()

    async def command(self, *arguments: Any) -> object:
        op, *args = arguments
        self.calls[op] += 1
        if self.down:
            raise OSError("offline")
        if op == "GET":
            return self.data.get(args[0])
        if op == "SET":
            if args[0] in self.data:
                self.contended.set()
                return None
            self.data[args[0]] = args[1]
            return True
        if op == "DEL":
            self.data.pop(args[0], None)
            return 1
        assert op == "EVAL"
        _, count, lock, *rest = args
        if self.data.get(lock) != rest[count - 1]:
            return 0
        if count == 2:
            self.data[rest[0]] = rest[3]
        del self.data[lock]
        return 1

    async def aclose(self) -> None:
        pass


def test_session_allowlist_revoke_and_logout_between_replicas() -> None:
    h = Harness()
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32), demo_mode_enabled=True)
    sessions = SharedSessions(h.uow, lambda: JwtAuthService(config))

    def replica() -> TestClient:
        return TestClient(create_control_plane_app(config, h.uow, shared_sessions=True))

    def login(name: str, admin: bool = False) -> dict[str, str]:
        user = h.principal.model_copy(
            update={"principal_id": name, "roles": ("platform-admin",) if admin else ()}
        )
        return {"Authorization": "Bearer " + sessions.issue(user).access_token}

    with replica() as a, replica() as b:
        user = login("alice")
        other = login("alice")
        admin = login("supervisor", True)
        assert a.post("/api/auth/demo-token").status_code == 404
        assert a.post("/api/auth/internal-mcp-token", headers=user).status_code == 403
        token = JwtAuthService(config).issue_user_token(h.principal).access_token
        assert (
            b.get("/api/auth/me", headers={"Authorization": "Bearer " + token}).status_code == 401
        )
        assert b.get("/api/auth/me", headers=user).status_code == 200
        assert a.post("/api/auth/logout", headers=user).status_code == 204
        assert b.get("/api/auth/me", headers=user).status_code == 401
        assert b.get("/api/auth/me", headers=other).status_code == 200
        path = "/api/v1/admin/accounts/alice/revoke"
        assert b.post(path, headers=other).status_code == 403
        assert a.post(path, headers=admin).status_code == 200
        assert b.get("/api/auth/me", headers=other).status_code == 401
        with h.uow() as tx:
            row = tx.records.get(AccountSessions, account_key(h.principal))
            assert row.version == 4 and row.entries == () and row.min_token_iat > 0
            with pytest.raises(ConcurrentWriteConflictError):
                tx.records.save(row)


def test_fail_closed_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    assert RedisSqlCache.from_env() is None
    for key, value in (
        ("ATLAS_SQL_CACHE_REDIS_URL", "redis://localhost:6379"),
        ("ATLAS_SQL_CACHE_KEY", "a" * 64),
    ):
        monkeypatch.setenv(key, value)
        with pytest.raises(ValueError):
            RedisSqlCache.from_env()
    monkeypatch.setenv("ATLAS_SQL_CACHE_NAMESPACE", "test")
    monkeypatch.setenv("ATLAS_JWT_SECRET", "a" * 64)
    with pytest.raises(ValueError):
        RedisSqlCache.from_env()
    with pytest.raises(ValueError):
        create_control_plane_app(workbench_enabled=True, shared_sessions=True)


async def test_ciphertext_bound_to_key_and_latest_lease() -> None:
    redis = Commands()
    cache = RedisSqlCache(
        redis, secrets.token_bytes(32), "test", wait_seconds=0.01, local_seconds=0
    )
    row = WarehouseQueryResult(columns=("region",), rows=(("east",),), row_count=1, elapsed_ms=1)

    async def get() -> WarehouseQueryResult:
        return row

    assert await cache.fill("alice", 30, get) == (row, False)
    assert await cache.get("alice") == row
    blob = redis.data[cache._key("alice")]
    assert b"east" not in blob
    redis.data[cache._key("bob")] = blob
    with pytest.raises(CacheUnavailable):
        await cache.get("bob")
    lock = cache._key("other") + ":lease"

    async def lost() -> WarehouseQueryResult:
        redis.data[lock] = b"successor"
        return row

    with pytest.raises(CacheUnavailable):
        await cache.fill("other", 30, lost)
    assert redis.data[lock] == b"successor" and cache._key("other") not in redis.data
    with pytest.raises(BackpressureRejectedError):
        await cache.fill("other", 30, get)
    redis.down = True
    with pytest.raises(CacheUnavailable):
        await cache.get("alice")


async def test_shared_cache_coalesces_and_rechecks_each_identity_and_epoch() -> None:
    h = Harness()
    redis, key = Commands(), secrets.token_bytes(32)
    engines = [
        GovernedSqlExecutionEngine(h.uow, h.db, RedisSqlCache(redis, key, "test")) for _ in range(2)
    ]
    h.db.release.clear()
    tasks = [
        asyncio.create_task(
            engines[i % 2].execute(raw_sql=QUERY, principal=h.principal, trace_id=f"burst_{i:04}")
        )
        for i in range(50)
    ]
    async with asyncio.timeout(15):
        await redis.contended.wait()
        h.db.release.set()
        results = await asyncio.gather(*tasks)
    assert all(r.status == "OK" and r.result and r.result.rows == (("alice",),) for r in results)
    assert len(h.db.handles) == 1
    with h.uow() as tx:
        for i in range(50):
            assert tx.audit_traces.get_by_trace_id(f"burst_{i:04}").principal_id == "alice"
    bob = h.principal.model_copy(update={"principal_id": "bob"})
    result = await engines[1].execute(raw_sql=QUERY, principal=bob, trace_id="bob_query")
    assert result.result and result.result.rows == (("bob",),)
    h.revoke("epoch")
    result = await engines[1].execute(raw_sql=QUERY, principal=h.principal, trace_id="new_epoch")
    assert result.status == "OK" and len(h.db.handles) == 3
    h.revoke("policy")
    result = await engines[0].execute(raw_sql=QUERY, principal=h.principal, trace_id="user_revoked")
    assert result.status == "DENIED" and result.result is None and len(h.db.handles) == 3
    assert not any(name.endswith("lease") for name in redis.data)
    assert all(e.registry.active_count == 0 for e in engines)


def test_revocation_while_assistant_result_is_private() -> None:
    from unittest.mock import AsyncMock, Mock

    from services.assistant.metering import BillingSession
    from services.assistant.service import AssistantOrchestrationService

    h = Harness()
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    sessions = SharedSessions(h.uow, lambda: JwtAuthService(config))
    token = "Bearer " + sessions.issue(h.principal).access_token
    other_replica = SharedSessions(h.uow, lambda: JwtAuthService(config))

    async def pause(*args: object, billing: BillingSession) -> dict[str, str]:
        with h.uow() as tx:
            billing.verify(tx)
        other_replica.logout(token)
        return {"answer_markdown": "private"}

    assistant = Mock(spec=AssistantOrchestrationService)
    assistant.query = AsyncMock(side_effect=pause)
    app = create_control_plane_app(config, h.uow, shared_sessions=True, assistant_service=assistant)
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/assistant/query", headers={"Authorization": token}, json={"question": "sales"}
        )
        assistant.query.assert_awaited_once()
        assert response.status_code == 401 and "private" not in response.text


async def test_cancelled_owner_releases_its_own_slot() -> None:
    redis = Commands()
    cache = RedisSqlCache(redis, secrets.token_bytes(32), "test")
    start = asyncio.Event()

    async def read() -> WarehouseQueryResult:
        start.set()
        await asyncio.Event().wait()
        raise AssertionError

    operation = asyncio.create_task(cache.fill("alice", 30, read))
    await asyncio.wait_for(start.wait(), 1)
    operation.cancel()
    with pytest.raises(asyncio.CancelledError):
        await operation
    assert not redis.data
