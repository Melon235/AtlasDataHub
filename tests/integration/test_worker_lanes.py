"""Compare shared and isolated dispatch at fixed two consumers. Verify the full drain."""

import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import perf_counter

import psycopg
import pytest
from alembic import command
from alembic.config import Config

from services.control_plane.database import ControlPool
from services.control_plane.schemas.jobs import CheckQuality, Job, Outbox, WorkerLane
from services.control_plane.schemas.reports import Review
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_work import dispatch_notices
from services.control_plane.services.transactions import Factory, account_key
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage9.test_jobs import ADMIN
from tests.stage10.fixtures import (
    CLAIM,
    HANDLER,
    INPUT,
    PROPOSE,
    REVIEWER,
    Scenario,
    scenario,
    staff,
)

pytestmark = pytest.mark.integration


def backlog(case: Scenario, ref: str, members: int, trial: int) -> tuple[str, set[str]]:
    svc = case.service
    key = f"lane-test-{trial:03}"
    owners = set()
    ref_ticket = ""
    for n in range(members):
        member = staff(f"staff-{n}")
        ticket = svc.dispute(member, ref, 1, key, INPUT).entity_id
        assert not ref_ticket or ticket == ref_ticket
        owners.add(account_key(member))
        ref_ticket = ticket
    svc.handle(HANDLER, ref_ticket, key, CLAIM)
    svc.handle(HANDLER, ref_ticket, key, PROPOSE)
    case.portal.call(
        svc.decide,
        REVIEWER,
        ref_ticket,
        key,
        Review(expected_version=3, verdict="REJECT", reason="本期仍使用原口径"),
    )
    for _ in range((members + 63) // 64):
        with svc.factory() as tx:
            tx.set_queue_claim()
            assert dispatch_notices(tx)
            tx.commit()
    return ref_ticket, owners


def compete(
    a: Factory, b: Factory, priority: str, split: bool, expected: int
) -> tuple[float, float]:
    gate = Barrier(3, timeout=20)

    def consume(factory: Factory, lane: WorkerLane) -> list[tuple[str, float]]:
        service = JobService(factory, lane=lane)
        seen = []
        gate.wait()
        for _ in range(expected + 3):
            sent = service.relay()
            lease = service.claim()
            if lease:
                job = service.complete(lease)
                assert job.state == "SUCCEEDED"
                seen.append((job.record_id, perf_counter()))
            elif not sent:
                return seen
        raise AssertionError("Unbounded lane drain")

    with ThreadPoolExecutor(2) as workers:
        x = workers.submit(consume, a, "critical" if split else "all")
        y = workers.submit(consume, b, "notifications" if split else "all")
        start = perf_counter()
        gate.wait()
        all_done = x.result() + y.result()
    times = dict(all_done)
    assert len(all_done) == len(times) == expected + 1
    return 1000 * (times[priority] - start), 1000 * (max(times.values()) - start)


def test_worker_lane_backlog(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    n = int(os.getenv("ATLAS_TEST_LANE_NOTICES", "12"))
    rounds = int(os.getenv("ATLAS_TEST_LANE_ROUNDS", "1"))
    assert 2 <= n <= 5000 and 1 <= rounds <= 5
    driver = publish_orders(resource, pipeline, env, 1001)
    a, b = ControlPool(isolated[0], size=2), ControlPool(isolated[0], size=2)
    for pool in (a, b):
        pool.open()
        request.addfinalizer(pool.close)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    with scenario(a.uow, driver) as case:
        report = case.publish()
        for trial in range(2 * rounds):
            split = trial % 4 in (1, 2)
            ticket, owners = backlog(case, report, n, trial)
            critical = JobService(a.uow, lane="critical")
            payload = CheckQuality(asset_id=pipeline.asset.asset_id)
            quality = critical.check_quality(ADMIN, f"quality-{trial:03}", payload).entity_id
            if trial == 0 and rounds == 1:
                # Pending notifications and a quality check predate the lane migration.
                command.downgrade(Config("alembic.ini"), "20261219_0010")
                command.upgrade(Config("alembic.ini"), "head")
            with a.uow() as tx:
                assert tx.records.get(Outbox, quality).lane == "critical"
                assert tx.records.get(Job, quality).state == "PENDING"
                assert {(s.lane, s.category, s.count) for s in tx.records.queue_health()} == {
                    ("notifications", "outbox", n),
                    ("critical", "outbox", 1),
                }
            elapsed, total = compete(a.uow, b.uow, quality, split, n)
            assert critical.quality_result(ADMIN, quality).result in ("PASS", "FLAGGED")
            with psycopg.connect(isolated[0]) as con:
                rows = con.execute(
                    "SELECT n.owner FROM inbox_notices n JOIN job_effects e USING(record_id) "
                    "WHERE n.subject=%s AND n.kind='REPORT_NOTICE'",
                    (ticket,),
                ).fetchall()
                assert len(rows) == n and {r[0] for r in rows} == owners
            if reporter:
                reporter.write_line(
                    f"stage16 lanes split={int(split)} trial={trial + 1} notices={n} critical_ms={elapsed:.2f} drain_ms={total:.2f}"
                )
