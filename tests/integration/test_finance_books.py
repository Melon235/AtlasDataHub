"""Real PostgreSQL accounting totals, cross-pool replays and period-boundary races."""

import os
import secrets
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import perf_counter

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy.exc import DBAPIError

from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.schemas.exports import Export
from services.control_plane.schemas.finance import LoadOrders, ReopenPeriod, StartBook
from services.control_plane.schemas.report_rules import ProposeRule
from services.control_plane.schemas.reports import Review
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_work import ExportWorker
from services.control_plane.services.exports import ExportService
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.report_rules import RuleService
from services.orchestrator.catalog import Pipeline
from services.orchestrator.resources import WarehouseMaterializerResource
from tests.integration.test_postgres_redis_dagster_integration import env as env
from tests.integration.test_postgres_redis_dagster_integration import isolated as isolated
from tests.integration.test_postgres_redis_dagster_integration import pipeline as pipeline
from tests.integration.test_postgres_redis_dagster_integration import resource as resource
from tests.integration.test_report_exports import publish_orders
from tests.stage10.fixtures import MONTH, PUBLISHER, REVIEWER, scenario
from tests.stage12.support import issue
from tests.stage13.support import REQUEST
from tests.stage15.support import (
    APPROVE,
    CONTROLLER,
    ERP,
    MAKER,
    adjust,
    batch,
    confirm,
    event,
    mirrored,
    remittances,
)

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("legacy_books")]


def test_settlement_close_race(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
    pytestconfig: pytest.Config,
) -> None:
    n = int(os.environ.get("ATLAS_TEST_FINANCE_ROWS", "1003"))
    if not 1001 <= n <= 1_000_000:
        raise ValueError("Test volume must be 1001..1000000")
    driver = publish_orders(resource, pipeline, env, n)
    a, b = ControlPool(isolated[0]), ControlPool(isolated[0])
    for db in (a, b):
        db.open()
        request.addfinalizer(db.close)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(a.uow, lambda: cipher)
    peer = FinanceService(b.uow, lambda: cipher)
    reporter = pytestconfig.pluginmanager.get_plugin("terminalreporter")
    with scenario(a.uow, driver) as case:
        ref = case.publish()
        # Window activation and overlap checks also run against the relational schema.
        rules = RuleService(a.uow, case.service.clients)
        window = ProposeRule(
            expected_version=1, starts="2026-10", through="2027-01", reason="季度报表按净值列示"
        )
        rule = rules.propose(PUBLISHER, ref, "propose-new-rule", window).entity_id
        proof = case.portal.call(rules.evidence, REVIEWER, rule)
        review = Review(
            expected_version=1, verdict="APPROVE", reason="已复核制度", evidence_digest=proof.digest
        )
        case.portal.call(rules.review, REVIEWER, rule, "approve-new-rule", review)
        assert rules.get(PUBLISHER, rule).state == "APPROVED"
        conflict = rules.propose(PUBLISHER, ref, "propose-overlap", window).entity_id
        with pytest.raises(EntityConflictError):
            case.portal.call(rules.review, REVIEWER, conflict, "approve-overlap", review)
        assert rules.get(PUBLISHER, conflict).state == "PROPOSED"

        amended = window.model_copy(update={"supersedes": rule, "starts": "2026-12"})
        replacement = rules.propose(PUBLISHER, ref, "propose-replacement", amended).entity_id
        case.portal.call(rules.review, REVIEWER, replacement, "amend-approval", review)
        assert rules.get(PUBLISHER, replacement).supersedes == rule
        assert len(rules.list_for_report(PUBLISHER, ref)) == 3
        start = perf_counter()
        issue(a.uow, MAKER)
        file = (
            ExportService(a.uow, lambda: cipher)
            .request(MAKER, ref, 1, "month-orders", REQUEST)
            .entity_id
        )
        worker = ExportWorker(b.uow, case.service.clients()[0], cipher)
        pages = (n + 999) // 1000
        for _ in range(pages + 3):
            if not case.portal.call(worker.tick):
                break
        with a.uow() as tx:
            export = tx.records.get(Export, file)
            assert export.state == "READY" and export.parts == pages and export.rows_written == n
        exported = perf_counter()
        if reporter:
            reporter.write_line(f"finance orders={n} export_s={exported - start:.2f} pages={pages}")
        result = svc.start(MAKER, "new-month", StartBook(export_id=file))
        assert result.entity_id == ref
        first = LoadOrders(expected_version=result.entity_version, export_id=file)
        loaded = svc.load(MAKER, ref, "temporary-import", first)
        result = peer.reset(
            MAKER,
            ref,
            "reset-import",
            LoadOrders(expected_version=loaded.entity_version, export_id=file),
        )
        assert svc.get(CONTROLLER, ref).book.orders == 0
        for page in range(pages):
            body = LoadOrders(expected_version=result.entity_version, export_id=file)
            result = (svc if page % 2 else peer).load(MAKER, ref, f"page-{page:05}", body)
        imported = perf_counter()
        if reporter:
            reporter.write_line(f"finance orders={n} load_s={imported - exported:.2f}")
        loaded_book = svc.get(CONTROLLER, ref).book
        assert (
            loaded_book.orders,
            loaded_book.gross,
            loaded_book.refunds,
            loaded_book.unresolved,
        ) == (n, 1200 * n, 200 * n, n)
        stream = remittances(n)
        head = next(stream)
        barrier = Barrier(16, timeout=20)

        def deliver(i: int) -> int:
            barrier.wait()
            return (
                (svc if i % 2 else peer).ingest(ERP, ref, f"delivery-{i:03}", head).entity_version
            )

        with ThreadPoolExecutor(16) as pool:
            assert set(pool.map(deliver, range(16))) == {result.entity_version + 1}
        assert svc.get(MAKER, ref).book.events == 200
        for i, chunk in enumerate(stream, 1):
            (svc if i % 2 else peer).ingest(ERP, ref, f"settlement-{i:05}", chunk)
            if (i + 1) % 2000 == 0 and reporter:
                reporter.write_line(
                    f"finance batches={i + 1} post_s={perf_counter() - imported:.2f}"
                )
        journaled = perf_counter()
        open_items = svc.positions(MAKER, ref, "OPEN")
        differences = Counter(row.difference for row in open_items)
        assert differences == {
            "PAYMENT_AMOUNT": 32,
            "MISSING_SETTLEMENT": 1,
            "MISSING_ORDER": 1,
            "DUPLICATE_PAYMENT": 1,
            "REFUND_AMOUNT": 2,
        }
        view = peer.get(CONTROLLER, ref)
        assert view.book.events == 2 * n + 2 and view.book.unresolved == 37
        assert view.book.payments - view.book.returned == view.expected_close_cents == n * 1000
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "unresolved-close", confirm(view))
        for row in open_items:
            adjust(peer, row)
        verified = svc.get(CONTROLLER, ref)
        assert verified.book.unresolved == 0 and verified.book.adjusted == 37
        assert verified.book.cash_delta == 0
        request_close = confirm(verified)
        race = Barrier(2, timeout=10)
        refund = batch(event(300, 5, "boundary", refund=True))

        def close() -> bool:
            race.wait()
            try:
                svc.close(CONTROLLER, ref, "closing-original", request_close)
                return True
            except EntityConflictError:
                return False

        with ThreadPoolExecutor(1) as pool:
            attempt = pool.submit(close)
            race.wait()
            peer.ingest(ERP, ref, "boundary-refund", refund)
            won = attempt.result()
        after = svc.get(CONTROLLER, ref)
        if won:
            assert after.book.state == "CLOSED" and after.book.late_refunds == 5
        else:
            assert after.book.state == "OPEN" and after.book.unresolved == 1
            (difference,) = peer.positions(MAKER, ref, "OPEN")
            assert difference.order_id == 300 and difference.difference == "REFUND_AMOUNT"
            adjust(peer, difference, "SETTLEMENT")
            svc.close(CONTROLLER, ref, "closing-updated", confirm(svc.get(CONTROLLER, ref)))
        before = peer.closing(CONTROLLER, ref, 1)
        assert svc.get(MAKER, ref).book.state == "CLOSED"
        peer.ingest(ERP, ref, "replayed-boundary", refund)
        svc.ingest(ERP, ref, "always-after-close", batch(event(300, 7, "after-close", refund=True)))
        latest = svc.get(CONTROLLER, ref)
        assert latest.book.late_refunds == 7 + 5 * won
        assert before == svc.closing(MAKER, ref, 1)
        assert svc.order(MAKER, ref, 300).late_refunds == latest.book.late_refunds
        assert len(peer.postings(CONTROLLER, ref, order_id=300)) == 4
        assert all(row.snapshot.state == "OPEN" for row in svc.adjustments(MAKER, ref))
        assert before.snapshot.expected_close_cents - latest.book.late_refunds == 1000 * n - 12
        # Independent journal oracle reads the disposable control DB only.
        with psycopg.connect(isolated[0]) as con:
            assert con.execute(
                "SELECT count(*),count(distinct entry->>'event_id'),sum(CASE WHEN entry->>'kind'='PAYMENT' THEN 1 ELSE -1 END*(entry->>'amount_cents')::bigint) FROM finance_postings WHERE book_id=%s",
                (ref,),
            ).fetchone() == (2 * n + 4, 2 * n + 4, n * 1000 - 12)
            assert con.execute(
                "SELECT count(*),sum(gross-refunds),sum(payments-returned-late_refunds) FROM finance_positions WHERE book_id=%s",
                (ref,),
            ).fetchone() == (n + 1, n * 1000, n * 1000 - 12)
            assert con.execute(
                "SELECT amount FROM finance_carry WHERE source_book=%s", (ref,)
            ).fetchone() == (latest.book.late_refunds,)
        if reporter:
            reporter.write_line(
                f"finance orders={n} pages={pages} events={2 * n + 4} issues=37 replays=15 close_first={won} net={n * 1000 - 12} export_s={exported - start:.2f} load_s={imported - exported:.2f} post_s={journaled - imported:.2f} verify_s={perf_counter() - journaled:.2f}"
            )


def test_reissued_close_and_cross_period_refund_are_consistent_in_postgres(
    resource: WarehouseMaterializerResource,
    pipeline: Pipeline,
    env: dict[str, str],
    isolated: tuple[str, str],
    request: pytest.FixtureRequest,
) -> None:
    driver = publish_orders(resource, pipeline, env, 2)
    db = ControlPool(isolated[0])
    db.open()
    request.addfinalizer(db.close)
    issue(db.uow, MAKER)
    cipher = ExportCipher(secrets.token_bytes(32))
    svc = FinanceService(db.uow, lambda: cipher)
    with scenario(db.uow, driver) as case:
        prior = case.portal.call(
            case.service.publish,
            PUBLISHER,
            "publish-aug",
            MONTH.model_copy(update={"period": "2026-08"}),
        ).entity_id
        rules = RuleService(db.uow, case.service.clients)
        window = ProposeRule(
            expected_version=1, starts="2026-09", through="2026-09", reason="本期按实收考核"
        )
        rule = rules.propose(PUBLISHER, prior, "september-rule", window).entity_id
        evidence = case.portal.call(rules.evidence, REVIEWER, rule)
        action = Review(
            expected_version=1,
            verdict="APPROVE",
            reason="扣除退款",
            evidence_digest=evidence.digest,
        )
        case.portal.call(rules.review, REVIEWER, rule, "verify-september", action)
        current = case.publish()
        assert case.service.read(MAKER, current).amount_cents == 2000
        for ref in (prior, current):
            file = (
                ExportService(db.uow, lambda: cipher)
                .request(MAKER, ref, 1, "sales-" + ref, REQUEST)
                .entity_id
            )
            worker = ExportWorker(db.uow, case.service.clients()[0], cipher)
            for _ in range(4):
                if not case.portal.call(worker.tick):
                    break
            svc.start(MAKER, "start-" + ref, StartBook(export_id=file))
            svc.load(MAKER, ref, "load-" + ref, LoadOrders(expected_version=1, export_id=file))
        imported = batch(
            event(2, 9000, "aug-pay", month=8), event(2, 100, "aug-refund", refund=True, month=8)
        )
        svc.ingest(ERP, prior, "paid-aug", imported)
        svc.close(CONTROLLER, prior, "first-close", confirm(svc.get(MAKER, prior)))
        original = svc.closing(MAKER, prior, 1)
        request_reopen = ReopenPeriod(
            expected_version=original.snapshot.book.version, reason="月结复核"
        )
        opening = svc.reopen(MAKER, prior, "prior-reopen", request_reopen)
        svc.review_reopen(CONTROLLER, prior, opening.entity_id, "review-reopen", APPROVE)
        svc.close(CONTROLLER, prior, "second-close", confirm(svc.get(CONTROLLER, prior)))
        assert svc.closing(MAKER, prior, 2).previous == original.record_id
        svc.ingest(ERP, current, "paid-september", batch(*mirrored(3), *mirrored(6)))
        svc.ingest(ERP, prior, "return-august", batch(event(2, 100, "late-return", refund=True)))
        due = svc.get(CONTROLLER, current)
        assert due.carry_events == 1 and due.expected_close_cents == 1900
        svc.close(CONTROLLER, current, "september-close", confirm(due))
        assert svc.closing(MAKER, current, 1).rule_id == rule
        assert svc.closing(MAKER, prior, 1) == original
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, prior, "too-late", batch(event(2, 1, "too-late", refund=True)))
        with pytest.raises(DBAPIError, match="Retain the finance schema"):
            command.downgrade(Config("alembic.ini"), "20261219_0009")
        assert svc.closing(MAKER, prior, 1) == original
