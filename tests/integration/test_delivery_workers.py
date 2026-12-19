"""PostgreSQL admission, crash atomicity, replay and irreversible accounting history."""

import multiprocessing
import os
import secrets
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from unittest.mock import patch

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import DBAPIError

from services.control_plane.database import ControlPool, control_uow
from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.repositories.records import PostgresRecords
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.deliveries import PostedPart
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services import delivery_work
from services.control_plane.services.deliveries import DeliveryService
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.transactions import audit
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import scenario
from tests.stage15.support import CONTROLLER, ERP, MAKER, confirm
from tests.stage17.quarter import PeriodInput
from tests.stage17.support import ISSUER, SEAL, declaration, deliver, intake

pytestmark = pytest.mark.integration


def _exit_during_transaction() -> None:
    def shutdown(*_: object) -> None:
        os._exit(43)

    with patch("services.control_plane.services.delivery_work.audit", side_effect=shutdown):
        DeliveryWorker(control_uow).tick()
    raise AssertionError("Checkpoint was never reached")


def _exit_after_commit() -> None:
    assert DeliveryWorker(control_uow).tick()
    os._exit(44)


def interrupt(*, after: bool) -> None:
    ctx = multiprocessing.get_context("spawn")
    child = ctx.Process(target=_exit_after_commit if after else _exit_during_transaction)
    child.start()
    try:
        child.join(45)
        assert child.exitcode == (44 if after else 43)
    finally:
        if child.is_alive():
            child.terminate()
            child.join(15)


def test_delivery_claim_recovery(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    stream = PeriodInput(9, 1601)
    driver = publish_orders(resource, pipeline, env, stream.orders)
    a, b = ControlPool(isolated[0], size=6), ControlPool(isolated[0], size=6)
    for instance in (a, b):
        instance.open()
        request.addfinalizer(instance.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(a.uow, lambda: cipher)
    with scenario(a.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda line: None)
        apis = intake(a.uow), DeliveryService(b.uow)
        api = apis[0]
        plan = declaration(svc.get(CONTROLLER, ref).book, stream.batches())
        uid = api.declare(ISSUER, ref, "manifest-once", plan).entity_id
        packets = list(stream.batches())
        start = Barrier(8, timeout=20)

        def replay(i: int) -> CommandResult:
            start.wait()
            return apis[i % 2].accept(ERP, ref, uid, 1, "first-delivery", packets[0])

        def upload(n: int) -> CommandResult:
            return apis[n % 2].accept(ERP, ref, uid, n, f"packet-number-{n}", packets[n - 1])

        with ThreadPoolExecutor(8) as pool:
            receipts = list(pool.map(replay, range(8)))
            assert sum(not r.replayed for r in receipts) == 1
            assert len({r.original_trace for r in receipts}) == 1
            results = list(pool.map(upload, range(stream.parts, 2, -1)))
            assert len({r.entity_id for r in results}) == stream.parts - 2
        assert api.status(ERP, ref, uid).missing == (2,)
        with pytest.raises(EntityConflictError):
            api.seal(ISSUER, ref, uid, "missing-part", SEAL)
        upload(2)
        api.seal(ISSUER, ref, uid, "sealed-okay", SEAL)
        assert api.status(ERP, ref, uid).delivery.state == "READY"
        interrupt(after=False)
        assert svc.get(CONTROLLER, ref).book.events == 0
        assert not svc.postings(MAKER, ref)
        assert api.status(MAKER, ref, uid).delivery.processed == 0
        interrupt(after=True)
        cursor = api.status(MAKER, ref, uid).delivery.processed
        assert 0 < cursor < stream.parts
        partial = svc.get(CONTROLLER, ref)
        assert partial.book.events == cursor * 200
        stale = confirm(partial)
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "open-work", stale)

        def drain(db: ControlPool) -> None:
            worker = DeliveryWorker(db.uow)
            for _ in range(stream.parts + 1):
                if not worker.tick():
                    return
            raise AssertionError("Unexpected requeue")

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(drain, (a, b)))
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "old-confirmation", stale)
        stream.finish(svc, ref)
        with a.uow() as tx:
            posted = tx.records.page(PostedPart, {"book_id": ref})
            assert sorted(r.ordinal for r in posted) == list(range(1, stream.parts + 1))
        with psycopg.connect(isolated[0], autocommit=True) as db:
            assert db.execute(
                "SELECT count(*),count(DISTINCT entry->>'event_id') FROM finance_postings"
            ).fetchone() == (3202, 3202)
            for statement in (
                "UPDATE finance_books SET required_sources='[]',deliveries='[]'",
                "UPDATE finance_deliveries SET declaration=declaration||'{\"reason\":\"replace\"}', version=version+1, state='SUPERSEDED'",
                "UPDATE finance_deliveries SET processed=0, version=version+1, state='SUPERSEDED'",
                "DELETE FROM finance_delivery_parts WHERE ordinal=2",
            ):
                with pytest.raises(psycopg.errors.RaiseException):
                    db.execute(statement)
            with pytest.raises(psycopg.Error):
                db.execute("UPDATE finance_posted_parts SET prefix=repeat('a',64)")
        with pytest.raises(DBAPIError, match="Retain the finance schema"):
            command.downgrade(Config("alembic.ini"), "20261219_0011")
        assert api.status(MAKER, ref, uid).delivery.state == "POSTED"
        assert svc.closing(MAKER, ref, 1).snapshot.expected_close_cents == 1_601_000


def test_close_cannot_overtake_a_final_delivery(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    """Observe an actual competing gate, with no timing assumption about PostgreSQL."""
    stream = PeriodInput(9, 3)
    driver = publish_orders(resource, pipeline, env, stream.orders)
    a, b = ControlPool(isolated[0], size=2), ControlPool(isolated[0], size=2)
    for instance in (a, b):
        instance.open()
        request.addfinalizer(instance.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(a.uow, lambda: cipher)
    competitor = FinanceService(b.uow, lambda: cipher)
    with scenario(a.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda line: None)
    api = intake(a.uow)
    uid = deliver(api, svc.get(CONTROLLER, ref).book, *stream.batches())
    stale = confirm(competitor.get(CONTROLLER, ref), expected_events=6)
    entered, release, contended = Event(), Event(), Event()
    gate = PostgresRecords.try_gate

    def watch(store: PostgresRecords, key: int) -> bool:
        acquired = gate(store, key)
        if not acquired:
            contended.set()
        return acquired

    def hold(tx: Tx, p: Principal, action: str, domains: tuple[str, ...]) -> str:
        result = audit(tx, p, action, domains)
        entered.set()
        assert release.wait(15)
        return result

    with (
        patch.object(delivery_work, "audit", hold),
        patch.object(PostgresRecords, "try_gate", watch),
        ThreadPoolExecutor(2) as executor,
    ):
        posting = executor.submit(DeliveryWorker(a.uow).tick)
        try:
            assert entered.wait(15)
            assert competitor.get(CONTROLLER, ref).book.events == 0
            early = executor.submit(competitor.close, CONTROLLER, ref, "close-earlier", stale)
            assert contended.wait(5)
        finally:
            release.set()
        assert posting.result(timeout=10)
        with pytest.raises(EntityConflictError):
            early.result(timeout=10)

    assert api.status(CONTROLLER, ref, uid).delivery.state == "POSTED"
    confirmed = confirm(competitor.get(CONTROLLER, ref))
    race = Barrier(2, timeout=10)

    def close(n: int) -> str | None:
        race.wait()
        key = f"close-fresh-{n}"
        try:
            (svc, competitor)[n].close(CONTROLLER, ref, key, confirmed)
            return key
        except EntityConflictError:
            return None

    with ThreadPoolExecutor(2) as executors:
        results = list(executors.map(close, (0, 1)))
    (winner,) = [key for key in results if key]
    assert competitor.close(CONTROLLER, ref, winner, confirmed).replayed
    final = svc.closing(CONTROLLER, ref, 1)
    assert final.snapshot.expected_close_cents == 3000 and final.snapshot.book.events == 6
    with psycopg.connect(isolated[0]) as con:
        assert con.execute("SELECT count(*) FROM finance_closings").fetchone() == (1,)


@pytest.mark.usefixtures("legacy_books")
def test_migrate_existing_journal(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    """Upgrade a populated 0011 schema and close its pre-existing synchronous book."""
    stream = PeriodInput(9, 3)
    driver = publish_orders(resource, pipeline, env, stream.orders)
    pool = ControlPool(isolated[0])
    pool.open()
    request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(pool.uow, lambda: cipher)
    with scenario(pool.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda line: None)
        stream.synchronous(svc, ref, lambda line: None)
        snapshot = svc.get(CONTROLLER, ref)
        command.downgrade(Config("alembic.ini"), "20261219_0011")
        with psycopg.connect(isolated[0]) as connection:
            assert connection.execute(
                "SELECT count(*) FROM finance_books b WHERE NOT (to_jsonb(b) ? 'required_sources')"
            ).fetchone() == (1,)
        command.upgrade(Config("alembic.ini"), "head")
        assert svc.get(CONTROLLER, ref) == snapshot
        stream.finish(svc, ref)
