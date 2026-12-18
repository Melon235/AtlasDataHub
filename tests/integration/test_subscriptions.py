"""Two independent control pools, competing schedulers, and real monthly publications."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier

import psycopg
import pytest
from alembic import command
from alembic.config import Config

from services.control_plane.database import ControlPool
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.jobs import Effect, Job, Notice
from services.control_plane.schemas.subscriptions import (
    Alarm,
    ChangeSubscription,
    Delivery,
    Fanout,
    ReportSeries,
)
from services.control_plane.services.jobs import JobService, LeaseLost
from services.control_plane.services.report_schedule import SubscriptionScheduler, series_key
from services.control_plane.services.subscriptions import SubscriptionService
from services.control_plane.services.transactions import account_key
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_monthly_reporting import publish_data
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.stage10.fixtures import scenario, staff
from tests.stage12.support import DAILY, INSTANT, issue, overdue

pytestmark = pytest.mark.integration


@pytest.fixture
def pools(
    isolated: tuple[str, str], request: pytest.FixtureRequest
) -> tuple[ControlPool, ControlPool]:
    replicas = ControlPool(isolated[0]), ControlPool(isolated[0])
    for pool in replicas:
        pool.open()
        request.addfinalizer(pool.close)
    return replicas


def test_subscription_queue_isolation_is_transaction_local(isolated: tuple[str, str]) -> None:
    with psycopg.connect(isolated[0]) as connection:
        for mode in ("serializable", "read committed", "serializable"):
            with PostgresControlPlaneUnitOfWork(connection) as tx:
                if mode == "read committed":
                    tx.set_queue_claim()
                assert connection.execute("SHOW transaction_isolation").fetchone() == (mode,)
                tx.commit()


def test_subscription_publication_checkpoint_and_private_receipts(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    pools: tuple[ControlPool, ControlPool],
) -> None:
    driver = publish_data(resource, pipeline, env)
    factory = pools[0].uow
    services = [SubscriptionService(db.uow) for db in pools]
    with scenario(factory, driver) as case:
        report = case.publish()
        followers = [staff(f"watch_{i}") for i in range(100)]
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda p: issue(factory, p), followers))
        together = Barrier(len(followers), timeout=20)

        def follow(index: int) -> str:
            together.wait()
            return (
                services[index % 2]
                .create(followers[index], report, "monthly-watch", INSTANT)
                .entity_id
            )

        with ThreadPoolExecutor(max_workers=100) as pool:
            assert len(set(pool.map(follow, range(100)))) == 100
        ref = case.prepare(report)
        case.accept(ref)
        assert JobService(factory).tick()
        case.release(ref)
        # The publication transaction inserted one checkpoint, not 100 downstream jobs.
        with factory() as tx:
            assert not tx.records.page(Job, {"kind": "REPORT_DELIVERY"})
            (raw,) = tx.records.page(Fanout, {"state": "WAITING"})
            assert raw.queued == 0
        assert SubscriptionScheduler(factory).fan_out()
        with factory() as tx:
            partial = tx.records.get(Fanout, raw.record_id)
            assert partial.state == "WAITING" and partial.queued == 32 and partial.cursor

        # Drop the first scheduler. Its successors have no in-process cursor.
        workers = Barrier(6, timeout=10)

        def compete(index: int) -> None:
            workers.wait()
            local = pools[index % 2].uow
            schedule = SubscriptionScheduler(local)
            jobs = JobService(local)
            for _ in range(256):
                dispatched = schedule.tick()
                sent = jobs.relay()
                claimed = jobs.claim()
                if claimed is not None:
                    jobs.complete(claimed)
                elif not sent and not dispatched:
                    return
            raise AssertionError("Unbounded worker loop")

        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(compete, range(6)))
        with factory() as tx:
            completed = tx.records.get(Fanout, raw.record_id)
            assert completed.state == "DONE" and completed.queued == 100 and completed.version == 5
            notices = tx.records.page(Notice, {"kind": "REPORT_DELIVERY"}, limit=101)
            assert len(notices) == 100 and {row.owner for row in notices} == {
                account_key(p) for p in followers
            }
            deliveries = tx.records.page(Delivery, {"edition_id": raw.record_id}, limit=101)
            assert len(deliveries) == 100 and {row.record_id for row in deliveries} == {
                row.record_id for row in notices
            }
            assert all(tx.records.get(Effect, row.record_id).fence >= 1 for row in notices)
        (notice,) = JobService(factory).inbox(followers[0], "sales")
        assert (
            services[1].open_delivery(followers[0], notice.record_id).edition.amount_cents == 18000
        )
        # Populated downgrade must leave the dispute workflow and its job history usable.
        command.downgrade(Config("alembic.ini"), "20261219_0006")
        command.upgrade(Config("alembic.ini"), "head")
        from services.control_plane.schemas.reports import Report

        with factory() as tx:
            assert not tx.records.page(Notice, {"kind": "REPORT_DELIVERY"})
            assert len(tx.records.page(Notice, {"kind": "REPORT_NOTICE"})) == 1
            series = tx.records.get(ReportSeries, series_key(tx.records.get(Report, report)))
            assert series.latest_report == report


def test_subscription_timer_contention_fences_cancel_and_reclaim(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    pools: tuple[ControlPool, ControlPool],
) -> None:
    driver = publish_data(resource, pipeline, env)
    first, second = pools[0].uow, pools[1].uow
    with scenario(first, driver) as case:
        report = case.publish()
        person = staff("clock_owner")
        issue(first, person)
        services = [SubscriptionService(db.uow) for db in pools]
        together = Barrier(16, timeout=15)

        def submit(index: int) -> tuple[str, bool]:
            together.wait()
            receipt = services[index % 2].create(person, report, "daily-report", DAILY)
            return receipt.entity_id, receipt.replayed

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(submit, range(16)))
        assert len({r[0] for r in results}) == 1 and sum(r[1] for r in results) == 15
        ref = results[0][0]
        overdue(first, ref)

        def fire(index: int) -> bool:
            together.wait()
            return SubscriptionScheduler(pools[index % 2].uow).schedule_one()

        with ThreadPoolExecutor(max_workers=16) as pool:
            assert sum(pool.map(fire, range(16))) == 1
        original = JobService(first)
        successor = JobService(second)
        assert original.relay()
        lease = original.claim()
        assert lease
        with first() as tx:
            assert tx.records.get(Alarm, ref).last_job == lease.record_id
            assert len(tx.records.page(Delivery, {"subscription_id": ref})) == 1
            tx.records.save(lease.advance(ready_at=tx.records.now() - timedelta(seconds=1)))
            tx.commit()
        newer = successor.claim()
        assert newer and lease.fence + 1 == newer.fence
        with pytest.raises(LeaseLost):
            original.complete(lease)
        successor.complete(newer)
        assert len(original.inbox(person, "sales")) == 1
        # An active configuration revision is independent of the timer cursor.
        services[0].change(
            person, ref, "pause-sub", ChangeSubscription(expected_version=1, action="PAUSE")
        )
        services[1].change(
            person, ref, "resume-sub", ChangeSubscription(expected_version=2, action="RESUME")
        )
        services[0].change(
            person, ref, "cancel-sub", ChangeSubscription(expected_version=3, action="CANCEL")
        )
        assert not SubscriptionScheduler(second).schedule_one()
        assert services[1].mine(person, "sales")[0].state == "CANCELLED"
