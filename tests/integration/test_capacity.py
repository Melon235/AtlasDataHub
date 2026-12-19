"""Real HTTP replicas under open-loop traffic, verified billing, publication and recovery."""

import asyncio
import os
import secrets
from collections.abc import Callable
from functools import partial
from uuid import uuid4

import httpx
import psycopg
import pytest

from benchmarks.capacity import fixed_rate
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool
from services.control_plane.schemas.quota import ChangeLimits, Limits
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.quota import QuotaService
from services.data_mcp.catalog import verify_publications
from services.data_mcp.executor import PostgresWarehouseReadOnlyExecutor
from services.data_mcp.server import create_data_mcp_app
from services.data_mcp.shared_cache import RedisConnection, RedisSqlCache
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.integration.test_reporting_scale import expand_catalog
from tests.stage5a.test_dual_repo_real_http_e2e import serve
from tests.stage10.fixtures import scenario, staff
from tests.stage11.test_quota import ADMIN
from tests.stage16.recovery import Background, prepare
from tests.stage16.replicas import CONFIG, ISSUER, Network, listeners
from tests.stage16.traffic import Reads, Traffic

pytestmark = pytest.mark.integration


async def exercise(
    plan: Network,
    routes: list[str],
    credentials: list[str],
    ref: str,
    table: str,
    background: Background | None,
    count: int,
    matrix: int,
    seconds: int,
    rate: int,
    reads: Reads,
    log: Callable[[str], None],
) -> int:
    async with httpx.AsyncClient(
        trust_env=False,
        timeout=35,
        limits=httpx.Limits(max_connections=128, max_keepalive_connections=64),
    ) as client:
        load = Traffic(client, routes, credentials[:4], plan.metrics, ref, table, count)
        await load.warmup()
        if len(credentials) > 4:
            load.credentials = credentials[4:]
            for phase in ("first", "repeat"):
                before = reads.aggregates
                previous = load.cache_hits
                window = await fixed_rate(load.visit, seconds, rate)
                hits = load.cache_hits - previous
                executed = reads.aggregates - before
                log(
                    f"stage16 population={len(load.credentials)} phase={phase} rate={rate} warehouse_sums={executed} hits={hits} "
                    + window.summary()
                )
                log("stage16 " + reads.diagnostics(before))
                await load.validate(window, log)
                # Comparing cold and repeat reads requires the same complete cohort.
                assert len(window.samples) == 5 * len(load.credentials)
                assert all(row.result == "ok" for row in window.samples)
                assert len(load.credentials) == hits + executed
                if phase == "first":
                    assert hits == 0
                    load.routes = routes[1:] + routes[:1]
        if matrix:
            rates = (15, 30, 45, 60) if os.getenv("ATLAS_TEST_CAPACITY_RAMP") == "1" else (rate,)
            for target in rates:
                before = reads.aggregates
                window = await fixed_rate(load.send, matrix, target)
                log(
                    f"stage16 compare replicas={plan.replicas} rate={target} warehouse_sums={reads.aggregates - before} "
                    + window.summary()
                )
                log("stage16 " + reads.diagnostics(before))
                await load.validate(window, log)
        if background:
            initial = await load.footprint()
            before = reads.aggregates
            async with asyncio.TaskGroup() as group:
                pressure = group.create_task(fixed_rate(load.send, seconds, rate))
                crash = group.create_task(background.interrupt(load))
                export = group.create_task(background.export())
                resources = group.create_task(load.monitor(initial, seconds))
            result = pressure.result()
            log(
                f"stage16 soak replicas={plan.replicas} rate={rate} warehouse_sums={reads.aggregates - before} "
                + result.summary()
            )
            log("stage16 resources " + resources.result())
            log("stage16 recovery " + crash.result() + " " + export.result())
            assert len(result.samples) == seconds * rate
            log("stage16 " + reads.diagnostics(before))
            await load.validate(result, log)
            assert sum(s.result == "ok" for s in result.samples) >= 0.95 * len(result.samples)
            assert sum(s.kind == "query" and s.result == "ok" for s in result.samples) > 0
            rejected = await load.overload()
            log(f"stage16 burst=48 rejected={rejected} reports=4/4 recovery=2/2")
        log(await load.timings())
        log(f"stage16 replicas={plan.replicas} " + await load.check_counts())
        return load.completed_queries


def test_capacity_and_worker_recovery(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    count = int(os.environ.get("ATLAS_TEST_CAPACITY_ORDERS", "1003"))
    size = int(os.environ.get("ATLAS_TEST_CAPACITY_ASSETS", "5"))
    recipients = int(os.environ.get("ATLAS_TEST_CAPACITY_RECIPIENTS", "10"))
    rate = int(os.environ.get("ATLAS_TEST_CAPACITY_RATE", "5"))
    seconds = int(os.environ.get("ATLAS_TEST_CAPACITY_SECONDS", "3"))
    matrix = int(os.environ.get("ATLAS_TEST_CAPACITY_MATRIX", "0"))
    ramp = os.getenv("ATLAS_TEST_CAPACITY_RAMP", "0")
    rotation = int(os.getenv("ATLAS_TEST_CAPACITY_ROTATE", "0"))
    population = int(os.getenv("ATLAS_TEST_CAPACITY_POPULATION", "0"))
    http_slots = int(os.getenv("ATLAS_TEST_CAPACITY_HTTP", "16"))
    query_slots = int(os.getenv("ATLAS_TEST_CAPACITY_QUERIES", "8"))
    if not (
        1001 <= count <= 1_000_000
        and 2 <= recipients <= 5000
        and 3 <= seconds <= 1800
        and 1 <= size <= 5000
        and (not population or (population == 100 and matrix == 0 and seconds * rate == 500))
        and ramp in {"0", "1"}
        and 0 <= rotation <= (2 if ramp == "1" else 0)
        and 4 <= query_slots < http_slots <= 128
        and http_slots % 4 == query_slots % 4 == 0
        and (1 if ramp == "1" else 0) <= matrix <= 120
        and 5 <= rate <= 100
    ):
        raise ValueError("Invalid sample, warmup or rate")
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")

    def log(line: str) -> None:
        if reporter:
            reporter.write_line(line)

    warehouse = publish_orders(resource, pipeline, env, count, history=count)
    db = ControlPool(isolated[0], size=6)
    mcp = ControlPool(isolated[0], size=6)
    for pool in (db, mcp):
        pool.open()
        request.addfinalizer(pool.close)
    expand_catalog(db.uow, pipeline, 1, size)
    quota = QuotaService(db.uow)
    limits = Limits(
        user_tokens=100_000_000,
        department_tokens=1_000_000_000,
        user_rpm=10000,
        department_rpm=100000,
        user_slots=12,
        department_slots=12,
        tenant_slots=12,
        queue_seconds=10,
    )
    quota.configure(ADMIN, "configure-load", ChangeLimits(expected_version=0, limits=limits))
    sessions = SharedSessions(db.uow, lambda: ISSUER)
    users = ["Bearer " + sessions.issue(staff(f"regional-{i}")).access_token for i in range(4)]
    users.extend(
        "Bearer " + sessions.issue(staff(f"visiting-{i}")).access_token for i in range(population)
    )
    collector = secrets.token_hex(32)
    cache = RedisSqlCache(
        RedisConnection("redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"]),
        secrets.token_bytes(32),
        uuid4().hex,
    )
    executor = PostgresWarehouseReadOnlyExecutor(
        lambda: psycopg.connect(env["WAREHOUSE_RO_DSN"], connect_timeout=5),
        verify_publications=partial(verify_publications, mcp.uow),
    )
    reads = Reads(executor)
    data_app = create_data_mcp_app(
        CONFIG, uow_factory=mcp.uow, warehouse_executor=reads, sql_cache=cache
    )
    completed = 0
    with scenario(db.uow, warehouse) as case, serve(data_app) as url:
        ref = case.publish()
        order: tuple[int, ...] = (1, 2, 4) if matrix else (4,) if population else (2,)
        order = order[rotation:] + order[:rotation]
        log(
            f"stage16 current={count} history={count} assets={size} users={len(users)} http_slots={http_slots} query_slots={query_slots} order={order}"
        )
        for replicas in order:
            work = None
            if not population and replicas == (4 if matrix else 2) and ramp != "1":
                work = prepare(
                    case,
                    ref,
                    recipients,
                    count,
                    isolated[0],
                    url,
                    ExportCipher(secrets.token_bytes(32)),
                )
            network = Network(isolated[0], collector, url, replicas, http_slots, query_slots)
            with listeners(network) as routes:
                completed += asyncio.run(
                    exercise(
                        network,
                        routes,
                        users,
                        ref,
                        pipeline.live,
                        work,
                        count,
                        matrix,
                        seconds,
                        rate,
                        reads,
                        log,
                    )
                )
    assert 0 < reads.aggregates <= completed
    assert reads.rows == (0 if ramp == "1" or population else count)
    log(
        f"stage16 warehouse_sums_including_warmup_and_burst={reads.aggregates} export_reads={reads.pages} export_rows={reads.rows}"
    )
    usage = quota.usage(ADMIN)
    assert usage.department_held == 0 and usage.department_spent == 37 * completed
    log(f"stage16 billable={completed} tokens={usage.department_spent} held=0")
