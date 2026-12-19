"""Opt in with make test-recovery. The runner supplies only its own disposable instances."""

import asyncio
import secrets
from time import perf_counter
from unittest.mock import patch
from uuid import uuid4

import psycopg
import pytest

from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    PersistenceError,
)
from services.control_plane.schemas.deliveries import PostedPart
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.finance import FinanceService
from services.data_mcp.executor import BackpressureRejectedError, WarehouseQueryResult
from services.data_mcp.shared_cache import CacheUnavailable, RedisConnection, RedisSqlCache
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import scenario
from tests.stage15.support import CONTROLLER
from tests.stage17.quarter import PeriodInput
from tests.stage17.support import deliver, intake
from tests.stage18.outage import Outage
from tests.stage18.permissions import settlement_dsn as settlement_dsn

pytestmark = pytest.mark.integration


async def cache_outage(
    env: dict[str, str], outage: Outage, worker: DeliveryWorker
) -> tuple[float, float, int]:
    endpoint = "redis://" + env["REDIS_HOST"] + ":" + env["REDIS_PORT"]
    cache = RedisSqlCache(
        RedisConnection(endpoint), secrets.token_bytes(32), uuid4().hex, local_seconds=0
    )
    calls = 0
    result = WarehouseQueryResult(columns=("n",), rows=((37,),), row_count=1, elapsed_ms=1)

    async def read() -> WarehouseQueryResult:
        nonlocal calls
        calls += 1
        return result

    try:
        assert await cache.get("cold") is None
        outage.suspend_cache(True)
        try:
            start = perf_counter()
            with pytest.raises(CacheUnavailable):
                await cache.fill("cold", 30, read)
            blocked = perf_counter() - start
            assert calls == 0
            # Finance persists in the control database and does not depend on the SQL cache.
            assert await asyncio.to_thread(worker.tick)
        finally:
            outage.suspend_cache(False)
        # A timed-out SET can be processed after the connection is lost.
        # Never steal a lease. A new request may get explicit backpressure
        # within the 6 s budget, then a later request can acquire after 9 s.
        resumed = perf_counter()
        rejections = 0
        async with asyncio.timeout(16):
            try:
                response = await cache.fill("cold", 30, read)
            except BackpressureRejectedError:
                rejections += 1
                assert calls == 0
                response = await cache.fill("cold", 30, read)
            assert response == (result, False)
            assert await cache.get("cold") == result and calls == 1
        return blocked, perf_counter() - resumed, rejections
    finally:
        await cache.aclose()


def test_restart_in_transaction(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    outage: Outage,
    settlement_dsn: str,
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    stream = PeriodInput(9, 1601)
    driver = publish_orders(resource, pipeline, env, stream.orders)
    db = ControlPool(isolated[0], size=1)
    db.open()
    request.addfinalizer(db.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(db.uow, lambda: cipher)
    with scenario(db.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda line: None)
    api = intake(db.uow)
    uid = deliver(api, svc.get(CONTROLLER, ref).book, *stream.batches())
    isolated_worker = ControlPool(settlement_dsn, size=1)
    isolated_worker.open()
    request.addfinalizer(isolated_worker.close)
    worker = DeliveryWorker(isolated_worker.uow)
    assert worker.tick()
    before = api.status(CONTROLLER, ref, uid).delivery
    assert 0 < before.processed < stream.parts
    old_book = svc.get(CONTROLLER, ref).book
    assert old_book.events == 200 * before.processed
    interrupted = False
    returned = False

    def crash(*args: object) -> None:
        nonlocal interrupted, returned
        assert not interrupted
        interrupted = True
        outage.reboot()
        returned = True

    # Only the worker's pool holds a live connection when the instance
    # stops. Reopen the idle observer independently before checking balances.
    db.close()
    start = perf_counter()
    with patch("services.control_plane.services.delivery_work.audit", side_effect=crash):
        with pytest.raises(PersistenceError) as failed:
            worker.tick()
    db.open()
    assert interrupted and returned and not isinstance(failed.value, ConcurrentWriteConflictError)
    assert api.status(CONTROLLER, ref, uid).delivery == before
    assert svc.get(CONTROLLER, ref).book == old_book
    with db.uow() as tx:
        assert len(tx.records.page(PostedPart, {"book_id": ref})) == before.processed
    assert worker.tick()
    resumed = perf_counter() - start
    blocked, restored, rejected = asyncio.run(cache_outage(env, outage, worker))
    for _ in range(stream.parts + 1):
        if not worker.tick():
            break
    assert api.status(CONTROLLER, ref, uid).delivery.state == "POSTED"
    stream.finish(svc, ref)
    with psycopg.connect(isolated[0]) as control:
        assert control.execute(
            "SELECT count(*),count(DISTINCT entry->>'event_id') FROM finance_postings"
        ).fetchone() == (3202, 3202)
        assert control.execute(
            "SELECT count(*),count(DISTINCT part_id) FROM finance_posted_parts"
        ).fetchone() == (17, 17)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    if reporter:
        reporter.write_line(
            f"recovery preserved_parts={before.processed} postgres_to_next_commit_s={resumed:.3f} "
            f"redis_cold_denied_s={blocked:.3f} redis_after_resume_s={restored:.3f} "
            f"backpressure={rejected} retained_events=3202 receipts=17 cents=1601000"
        )
