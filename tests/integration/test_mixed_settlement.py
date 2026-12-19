"""Fixed workload reusable against the Stage 17 baseline and optimized service."""

import asyncio
import json
import os
import secrets
from uuid import uuid4

import httpx
import psycopg
import pytest

from benchmarks.capacity import Window
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.database import ControlPool
from services.control_plane.schemas.quota import ChangeLimits, Limits
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.quota import QuotaService
from services.data_mcp.server import create_data_mcp_app
from services.data_mcp.shared_cache import RedisConnection, RedisSqlCache
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage5a.test_dual_repo_real_http_e2e import serve
from tests.stage10.fixtures import scenario, staff
from tests.stage11.test_quota import ADMIN
from tests.stage15.support import ERP
from tests.stage16.replicas import CONFIG, Network, listeners
from tests.stage16.replicas import ISSUER as AUTHORITY
from tests.stage16.traffic import Traffic
from tests.stage17.quarter import PeriodInput, verify_quarter
from tests.stage17.support import BANK, BANK_ISSUER, ISSUER
from tests.stage17.volume import verify_links
from tests.stage18.mixed import Feed, Uploads, exercise, prepare_feed
from tests.stage18.processes import consumers

pytestmark = pytest.mark.integration


def test_mixed_settlement(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ATLAS_SETTLEMENT_SOURCES", "ERP,BANK")
    count = int(os.getenv("ATLAS_TEST_PERIOD_ORDERS", "1003"))
    senders = int(os.getenv("ATLAS_TEST_SENDERS", "4"))
    seconds = int(os.getenv("ATLAS_TEST_MIXED_SECONDS", "3"))
    rate = int(os.getenv("ATLAS_TEST_MIXED_RATE", "5"))
    if not (
        1001 <= count <= 50000 and 2 <= senders <= 32 and 3 <= seconds <= 300 and 5 <= rate <= 60
    ):
        raise ValueError("Out of benchmark range")
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")

    def log(text: str) -> None:
        if reporter:
            reporter.write_line(text)

    warehouse = publish_orders(resource, pipeline, env, count, quarter=True)
    db = ControlPool(isolated[0], size=6)
    mcp = ControlPool(isolated[0], size=6)
    for pool in (db, mcp):
        pool.open()
        request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(db.uow, lambda: cipher)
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
    QuotaService(db.uow).configure(
        ADMIN, "configure-load", ChangeLimits(expected_version=0, limits=limits)
    )
    sessions = SharedSessions(db.uow, lambda: AUTHORITY)
    users = ["Bearer " + sessions.issue(staff(f"regional-{i}")).access_token for i in range(4)]
    ep, eu, bp, bu = [
        "Bearer " + sessions.issue(person).access_token
        for person in (ISSUER, ERP, BANK_ISSUER, BANK)
    ]
    cache = RedisSqlCache(
        RedisConnection("redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"]),
        secrets.token_bytes(32),
        uuid4().hex,
    )
    data_app = create_data_mcp_app(
        CONFIG, uow_factory=mcp.uow, warehouse_executor=warehouse, sql_cache=cache
    )
    books = []
    feeds: list[Feed] = []
    with scenario(db.uow, warehouse) as case:
        for month in (7, 8, 9):
            stream = PeriodInput(month, count)
            ref = stream.prepare(case, svc, log)
            books.append((stream, ref))
            feeds.append(prepare_feed(svc, ref, stream, "ERP", ep, eu))
            feeds.append(prepare_feed(svc, ref, stream, "BANK", bp, bu))
    log(f"mixed orders={count * 3} senders={senders} seconds={seconds} rate={rate}")
    metrics = secrets.token_hex(32)

    async def run(routes: list[str]) -> tuple[Uploads, Window]:
        async with httpx.AsyncClient(
            trust_env=False,
            timeout=35,
            limits=httpx.Limits(max_connections=128, max_keepalive_connections=64),
        ) as client:
            traffic = Traffic(client, routes, users, metrics, books[-1][1], pipeline.live, count)
            return await exercise(db, feeds, traffic, senders, seconds, rate, log)

    with serve(data_app) as url:
        plan = Network(isolated[0], metrics, url, 2, 16, 8)
        with listeners(plan) as routes, consumers(isolated[0], 2) as results:
            observations, window = asyncio.run(run(routes))
    result = observations.report(6 * count, results, window, log)
    for stream, ref in books:
        stream.finish(svc, ref)
    verify_quarter(isolated[0], count)
    verify_links(isolated[0], count)
    total = sum(len(feed.parts) for feed in feeds)
    with psycopg.connect(isolated[0]) as con:
        assert con.execute("""
            SELECT count(*),count(*) FILTER (WHERE p.ordinal=a.ordinal AND p.delivery_id=a.delivery_id)
            FROM finance_delivery_parts a LEFT JOIN finance_posted_parts p ON p.part_id=a.record_id
        """).fetchone() == (total, total)
        assert con.execute(
            "SELECT count(*) FROM finance_deliveries WHERE state='POSTED'"
        ).fetchone() == (6,)
    result.update(
        {
            "orders": 3 * count,
            "verified_events": 6 * count,
            "receipts": total,
            "closing_cents": 3000 * count,
            "read_seconds": seconds,
            "read_rate": rate,
            "senders": senders,
        }
    )
    log("mixed result=" + json.dumps(result, sort_keys=True, separators=(",", ":")))
    log(f"mixed verified_events={6 * count} receipts={total} closing_cents={3000 * count}")
