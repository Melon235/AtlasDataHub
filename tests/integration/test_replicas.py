"""Native multi-process miss coordination against a masked, published warehouse table."""

import secrets
from uuid import uuid4

import pytest
from dagster import materialize

from benchmarks.replicas import Burst, compare
from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthError, JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import control_uow
from services.control_plane.schemas.contracts import ClearanceLevel, Principal, RbacPolicySpec
from services.orchestrator.assets import _domain_assets
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.unit.test_repositories_uow import audit

pytestmark = pytest.mark.integration


def test_two_replicas(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    pytestconfig: pytest.Config,
) -> None:
    with resource.control.uow() as tx:
        tx.data_assets.create(pipeline.asset)
        tx.rbac_policies.create(
            RbacPolicySpec(
                policy_id="east_sales",
                principal_match="role:east",
                domain_id="sales",
                max_clearance=ClearanceLevel.INTERNAL,
                allowed_assets=(pipeline.asset.asset_id,),
                row_filter_sql="region = 'east'",
            ),
            audit=audit("create_access"),
        )
        tx.commit()
    assets, gate = _domain_assets(pipeline)
    assert materialize([*assets, gate], resources={"governance": resource}).success
    secret = secrets.token_hex(32)
    auth = JwtAuthService(JwtAuthConfig(signing_secret=secret))
    user = Principal(
        principal_id="reader",
        subject="reader",
        roles=("east",),
        authorized_domains=("sales",),
        clearance=ClearanceLevel.INTERNAL,
        tenant_id="acme",
    )
    sessions = SharedSessions(control_uow, lambda: auth)
    token = "Bearer " + sessions.issue(user).access_token
    burst = Burst(
        pipeline.live,
        "it_" + uuid4().hex,
        env["WAREHOUSE_RO_DSN"],
        "redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"],
        secrets.token_bytes(32),
        secret,
        token,
    )
    metrics = compare(burst)
    for name, samples in metrics.items():
        assert len(set(s.pid for s in samples)) == 2
        latencies = sorted(t for s in samples for t in s.latencies_ms)
        request_count = len(latencies)
        ok = sum(s.ok for s in samples)
        reads = sum(s.reads for s in samples)
        reasons = sorted(set(r for s in samples for r in s.reasons))
        reporter = pytestconfig.pluginmanager.getplugin("terminalreporter")
        if reporter:
            reporter.write_line(
                f"replicas {name} ok={ok}/{request_count} reads={reads} p95_ms={latencies[47]} p99_ms={latencies[49]} reasons={reasons}"
            )
        assert ok == request_count == 50 and reads == (1 if name == "redis" else 2)
        with control_uow() as tx:
            assert all(
                tx.audit_traces.get_by_trace_id(t).principal_id == "reader"
                for s in samples
                for t in s.traces
            )
    admin = user.model_copy(update={"principal_id": "supervisor", "roles": ("platform-admin",)})
    sessions.revoke("Bearer " + sessions.issue(admin).access_token, "reader")
    with pytest.raises(JwtAuthError):
        SharedSessions(control_uow, lambda: auth).require(token)


async def test_redis_fences_a_resumed_worker_after_lease_expiry(env: dict[str, str]) -> None:
    import asyncio

    from services.data_mcp.executor import WarehouseQueryResult
    from services.data_mcp.shared_cache import CacheUnavailable, RedisConnection, RedisSqlCache

    url = "redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"]
    key = secrets.token_bytes(32)
    namespace = "test_" + uuid4().hex
    first, second = (
        RedisSqlCache(RedisConnection(url), key, namespace, lease_ms=ms, local_seconds=0)
        for ms in (40, 2000)
    )
    started = asyncio.Event()
    ready = asyncio.Event()

    def result(n: int) -> WarehouseQueryResult:
        return WarehouseQueryResult(columns=("n",), rows=((n,),), row_count=1, elapsed_ms=1)

    async def delayed() -> WarehouseQueryResult:
        started.set()
        await ready.wait()
        return result(1)

    async def latest() -> WarehouseQueryResult:
        return result(2)

    try:
        async with asyncio.timeout(8):
            pending = asyncio.create_task(first.fill("scope", 3, delayed))
            await started.wait()
            assert await second.fill("scope", 3, latest) == (result(2), False)
            ready.set()
            with pytest.raises(CacheUnavailable):
                await pending
            assert await first.get("scope") == result(2)
    finally:
        ready.set()
        await first.delete("scope")
        await first.aclose()
        await second.aclose()
