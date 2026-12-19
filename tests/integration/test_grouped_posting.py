"""A later uniqueness conflict cannot commit a fresh event from the same part."""

import secrets
from unittest.mock import patch

import pytest

from services.control_plane.database import ControlPool
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.deliveries import PostedPart
from services.control_plane.schemas.finance import LoadOrders, StartBook
from services.control_plane.services import delivery_work
from services.control_plane.services.deliveries import DeliveryService
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.exports import ExportService
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.report_admission import try_enter
from services.control_plane.services.transactions import identity
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import MONTH, PUBLISHER, Scenario, scenario
from tests.stage12.support import issue
from tests.stage13.support import REQUEST
from tests.stage15.support import CONTROLLER, ERP, MAKER, batch, confirm, mirrored
from tests.stage17.quarter import PeriodInput
from tests.stage17.support import ISSUER, SEAL, declaration, deliver, intake
from tests.stage18.permissions import settlement_dsn as settlement_dsn

pytestmark = pytest.mark.integration


def test_grouped_posting_and_repair(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    settlement_dsn: str,
    request: pytest.FixtureRequest,
) -> None:
    stream = PeriodInput(9, 3)
    driver = publish_orders(resource, pipeline, env, stream.orders)
    writer, worker = ControlPool(isolated[0], size=2), ControlPool(settlement_dsn, size=1)
    for pool in (writer, worker):
        pool.open()
        request.addfinalizer(pool.close)

    def health() -> list[tuple[str, int, int]]:
        with writer.uow() as tx:
            samples = tx.records.delivery_health()
            assert all(r.idle >= 0 for r in samples)
            return [(r.state, r.count, r.remaining) for r in samples]

    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(writer.uow, lambda: cipher)
    with scenario(writer.uow, driver) as case:
        ref = stream.prepare(case, svc, lambda _: None)
    api = intake(writer.uow)
    first, second, third = (batch(*mirrored(i)) for i in (3, 6, 9))
    bad = batch(third.entries[0], first.entries[1])
    original = deliver(api, svc.get(MAKER, ref).book, first, bad, second)
    assert health() == [("READY", 1, 3)]
    jobs = DeliveryWorker(worker.uow)
    # Force both parts into the same attempt even on slow runners.
    with patch.object(delivery_work, "monotonic", return_value=1):
        assert jobs.tick()
    assert health() == [("READY", 1, 2)]
    assert jobs.tick() and not jobs.tick()
    blocked = api.status(MAKER, ref, original).delivery
    assert (blocked.processed, blocked.failure) == (1, "CONFLICT")
    assert health() == [("BLOCKED", 1, 2)]
    assert svc.order(MAKER, ref, 9).payments == 0
    assert svc.order(MAKER, ref, 6).payments == 0
    assert len(svc.postings(MAKER, ref)) == 2
    receipt = api.receipt(MAKER, ref, original, 1)
    plan = declaration(svc.get(MAKER, ref).book, [first, second, third], previous=blocked)
    replacement = api.declare(ISSUER, ref, "repair-journal", plan).entity_id
    assert health() == [("RECEIVING", 1, 2)]
    api.accept(ERP, ref, replacement, 3, "send-third", third)
    api.accept(ERP, ref, replacement, 2, "send-second", second)
    api.seal(ISSUER, ref, replacement, "seal-repair", SEAL)
    with patch.object(delivery_work, "monotonic", return_value=1):
        assert jobs.tick() and not jobs.tick()
    assert health() == []
    assert api.receipt(MAKER, ref, replacement, 1) == receipt
    with writer.uow() as tx:
        posted = tx.records.page(PostedPart, {"book_id": ref})
        assert sorted((r.ordinal, r.delivery_id) for r in posted) == [
            (1, original),
            (2, replacement),
            (3, replacement),
        ]
    assert len(svc.postings(MAKER, ref)) == 6
    stream.finish(svc, ref)
    assert svc.closing(CONTROLLER, ref, 1).snapshot.expected_close_cents == 3000


def _same_month(case: Scenario, svc: FinanceService, company: str) -> tuple[str, str, Principal]:
    # Same principal names, month, command keys, authorized sales fixture and ERP
    # event numbers. The ledger and the worker admission scope include the tenant.
    publisher, maker, owner, sender, reviewer = (
        p.model_copy(update={"tenant_id": company})
        for p in (PUBLISHER, MAKER, ISSUER, ERP, CONTROLLER)
    )
    for p in (maker, owner, sender):
        issue(svc.factory, p)
    ref = case.portal.call(case.service.publish, publisher, "same-publish", MONTH).entity_id
    file = (
        ExportService(svc.factory, svc.cipher)
        .request(maker, ref, 1, "same-export", REQUEST)
        .entity_id
    )
    exporter = ExportWorker(svc.factory, case.service.clients()[0], svc.cipher())
    assert case.portal.call(exporter.tick)
    assert case.portal.call(exporter.tick)
    header = svc.start(maker, "same-start", StartBook(export_id=file))
    svc.load(
        maker, ref, "same-load", LoadOrders(export_id=file, expected_version=header.entity_version)
    )
    api = DeliveryService(svc.factory)
    packet = batch(*mirrored(3), *mirrored(6), *mirrored(9))
    plan = declaration(svc.get(reviewer, ref).book, [packet])
    delivery = api.declare(owner, ref, "same-declaration", plan).entity_id
    api.accept(sender, ref, delivery, 1, "same-accept", packet)
    api.seal(owner, ref, delivery, "same-seal", SEAL)
    return ref, delivery, reviewer


def test_busy_tenant_does_not_stop_another_ledger(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    settlement_dsn: str,
    request: pytest.FixtureRequest,
) -> None:
    driver = publish_orders(resource, pipeline, env, 3)
    web = ControlPool(isolated[0], size=3)
    consumer = ControlPool(settlement_dsn, size=1)
    for pool in (web, consumer):
        pool.open()
        request.addfinalizer(pool.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(web.uow, lambda: cipher)
    api = DeliveryService(web.uow)
    with scenario(web.uow, driver) as case:
        left = _same_month(case, svc, "east-labs")
        right = _same_month(case, svc, "east-market")
    ref, uid, reviewer = left
    other, did, controller = right
    assert ref != other and uid != did
    worker = DeliveryWorker(consumer.uow)
    tenant = svc.get(reviewer, ref).book.tenant
    with web.uow() as busy:
        assert [r[1] for r in busy.records.delivery_candidates()] == [ref, other]
        assert try_enter(busy, identity("settlement-admission", tenant))
        assert worker.tick()
        assert not worker.tick()
        assert api.status(reviewer, ref, uid).delivery.state == "READY"
        assert api.status(controller, other, did).delivery.state == "POSTED"
        with pytest.raises(AuthorizationDeniedError):
            api.receipt(reviewer, other, did, 1)
    assert worker.tick() and not worker.tick()
    for book, delivery, who in (left, right):
        assert api.receipt(who, book, delivery, 1).delivery_id == delivery
        view = svc.get(who, book)
        assert (view.book.events, view.book.unresolved) == (6, 0)
        svc.close(who, book, "same-close", confirm(view))
        assert svc.closing(who, book, 1).snapshot.expected_close_cents == 3000
