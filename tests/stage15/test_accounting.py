import pytest
from pydantic import ValidationError

from services.control_plane.repositories.errors import (
    EntityConflictError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.schemas.finance import (
    Decision,
    LoadOrders,
    Payment,
    Position,
    ProposeAdjustment,
    ReopenPeriod,
    SettlementBatch,
    StartBook,
)
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.finance import FinanceService
from services.control_plane.services.finance_math import classify, occurrence
from services.control_plane.services.jobs import JobService
from tests.stage8.test_access import person
from tests.stage10.fixtures import MONTH, PUBLISHER, staff
from tests.stage13.support import exports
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
    open_book,
    sales,
)
from tests.unit.test_repositories_uow import audit


def test_replays_deduplicate_by_source_event_not_only_by_command() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        paid, refund = mirrored(3)
        part = event(3, 80, "first-return", refund=True)
        body = batch(paid, part, paid)
        result = svc.ingest(ERP, ref, "bank-first", body)
        replay = svc.ingest(ERP, ref, "bank-first", body)
        assert replay.replayed and replay.original_trace == result.trace_id
        assert (
            svc.ingest(ERP, ref, "other-command", batch(part, paid)).entity_version
            == result.entity_version
        )
        with pytest.raises(IdempotencyConflictError):
            svc.ingest(
                ERP, ref, "wrong-total", batch(refund, paid.model_copy(update={"amount_cents": 2}))
            )
        with pytest.raises(IdempotencyConflictError):
            svc.ingest(
                ERP, ref, "wrong-order", batch(part, part.model_copy(update={"order_id": 12}))
            )
        assert svc.get(CONTROLLER, ref).book.events == 2
        assert len(svc.postings(MAKER, ref)) == 2
        svc.ingest(ERP, ref, "rest-return", batch(event(3, 120, "second-return", refund=True)))
        (match,) = svc.positions(CONTROLLER, ref, "MATCHED")
        assert match.returned == 200 and match.payments == 1200
        with pytest.raises(AuthorizationDeniedError):
            svc.ingest(ERP, ref, "bank-source", SettlementBatch(source="BANK", entries=(paid,)))
        bank = staff("bank-teller", "report-exporter", "settlement:bank", "finance-controller")
        svc.ingest(bank, ref, "bank-source", SettlementBatch(source="BANK", entries=(paid,)))
        (row,) = svc.positions(MAKER, ref, "OPEN")
        assert row.difference == "DUPLICATE_PAYMENT" and row.payment_count == 2
        adjust(svc, row)
        reconciled = svc.get(MAKER, ref)
        assert reconciled.book.cash_delta == -1200 and reconciled.expected_close_cents == 1000
        with pytest.raises(AuthorizationDeniedError):
            svc.close(bank, ref, "bank-cannot-check", confirm(reconciled))
        with pytest.raises(EntityConflictError):
            svc.reset(
                MAKER,
                ref,
                "no-reset-after-journal",
                LoadOrders(
                    expected_version=reconciled.book.version, export_id=reconciled.book.export_id
                ),
            )


def test_fresh_events_invalidate_pending_decisions_and_reverse_adjustment_exactly_once() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        svc.ingest(ERP, ref, "initial-payment", batch(mirrored(3)[0]))
        (item,) = svc.positions(MAKER, ref, "OPEN")
        proposed = ProposeAdjustment(
            expected_version=item.version, accept="SETTLEMENT", reason="首笔退款未达"
        )
        proposal = svc.propose(MAKER, ref, 3, "pending-approval", proposed).entity_id
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "premature-close", confirm(svc.get(MAKER, ref)))
        svc.ingest(ERP, ref, "partial-refund", batch(event(3, 100, "first", refund=True)))
        with pytest.raises(EntityConflictError):
            svc.decide(CONTROLLER, ref, proposal, "old-decision", APPROVE)
        assert svc.adjustments(CONTROLLER, ref)[0].state == "SUPERSEDED"
        (fresh,) = svc.positions(MAKER, ref, "OPEN")
        with pytest.raises(EntityConflictError):
            svc.propose(MAKER, ref, 3, "stale-decision", proposed)
        adjust(svc, fresh, "SETTLEMENT")
        before = svc.get(CONTROLLER, ref)
        assert (
            before.book.sales_delta == 100
            and before.book.adjusted == 1
            and before.expected_close_cents == 1100
        )
        svc.ingest(ERP, ref, "last-refund", batch(event(3, 100, "second", refund=True)))
        after = svc.get(MAKER, ref)
        assert after.book.adjusted == after.book.unresolved == after.book.sales_delta == 0
        assert after.expected_close_cents == 1000
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "stale-close", confirm(before))
        for key, value in (
            ("expected_events", 10),
            ("expected_carry_events", 1),
            ("expected_cents", 999),
            ("expected_edition", "0" * 64),
        ):
            with pytest.raises(EntityConflictError):
                svc.close(
                    CONTROLLER,
                    ref,
                    "changed-assertion",
                    confirm(after).model_copy(update={key: value}),
                )


def test_rejection_reopen_and_reclose_are_independent_and_append_only() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        svc.ingest(ERP, ref, "initial-payment", batch(mirrored(3)[0]))
        (item,) = svc.positions(MAKER, ref, "OPEN")
        proposal = svc.propose(
            MAKER,
            ref,
            3,
            "try-resolution",
            ProposeAdjustment(expected_version=item.version, accept="SETTLEMENT", reason="待复核"),
        ).entity_id
        same = staff(MAKER.principal_id, "report-exporter", "finance-controller")
        with pytest.raises(AuthorizationDeniedError):
            svc.decide(same, ref, proposal, "self-approval", APPROVE)
        reject = Decision(expected_version=1, verdict="REJECT", reason="银行侧未入账")
        svc.decide(CONTROLLER, ref, proposal, "reject-adjustment", reject)
        (rejected,) = svc.positions(MAKER, ref, "OPEN")
        assert not rejected.adjustment_id
        adjust(svc, rejected)
        close = confirm(svc.get(CONTROLLER, ref))
        with pytest.raises(AuthorizationDeniedError):
            svc.close(same, ref, "self-closing", close)
        svc.close(CONTROLLER, ref, "close-first", close)
        first = svc.closing(CONTROLLER, ref, 1)
        assert first.snapshot.book.cash_delta == -200
        for i, verdict in enumerate((reject, APPROVE)):
            req = ReopenPeriod(
                expected_version=svc.get(MAKER, ref).book.version, reason="核实跨期回单"
            )
            approval = svc.reopen(MAKER, ref, f"reopen-{i:03}", req).entity_id
            with pytest.raises(AuthorizationDeniedError):
                svc.review_reopen(same, ref, approval, "self-reopen", APPROVE)
            with pytest.raises(EntityConflictError):
                svc.ingest(ERP, ref, "refund-during-review", batch(mirrored(3)[1]))
            svc.review_reopen(CONTROLLER, ref, approval, f"review-{i:03}", verdict)
        assert {r.state for r in svc.reopenings(CONTROLLER, ref)} == {"APPROVED", "REJECTED"}
        svc.ingest(ERP, ref, "new-payment", batch(mirrored(3)[1]))
        svc.close(CONTROLLER, ref, "close-again", confirm(svc.get(MAKER, ref)))
        second = svc.closing(CONTROLLER, ref, 2)
        assert second.previous == first.record_id and second.snapshot.book.cash_delta == 0
        assert first == svc.closing(MAKER, ref, 1) and second.snapshot.book.events == 2


def test_cross_period_refund_posts_once_cannot_double_spend_or_mutate_closed_neighbor() -> None:
    with exports(1) as case:
        ref = case.core.portal.call(
            case.core.service.publish,
            PUBLISHER,
            "august-key",
            MONTH.model_copy(update={"period": "2026-08"}),
        ).entity_id
        svc = open_book(case, ref)
        body = batch(
            event(2, 22200, "aug-payment", month=8),
            event(2, 400, "aug-return", refund=True, month=8),
        )
        svc.ingest(ERP, ref, "import-august", body)
        svc.close(CONTROLLER, ref, "close-august", confirm(svc.get(MAKER, ref)))
        saved = svc.closing(CONTROLLER, ref, 1)
        late = batch(event(2, 300, "late-august", refund=True))
        svc.ingest(ERP, ref, "after-close", late)
        svc.ingest(ERP, ref, "after-close-again", late)
        with pytest.raises(ScopeValidationError):
            svc.ingest(ERP, ref, "too-much", batch(event(2, 21501, "excess", refund=True)))
        with pytest.raises(EntityConflictError):
            svc.reopen(
                MAKER,
                ref,
                "carried-away",
                ReopenPeriod(expected_version=svc.get(MAKER, ref).book.version, reason="已结转"),
            )
        assert svc.closing(CONTROLLER, ref, 1) == saved
        current = case.report
        open_book(case)
        svc.ingest(ERP, current, "import-september", batch(*mirrored(3)))
        with pytest.raises(IdempotencyConflictError):
            svc.ingest(ERP, current, "wrong-destination", late)
        view = svc.get(CONTROLLER, current)
        assert (view.carry_cents, view.carry_events, view.expected_close_cents) == (300, 1, 700)
        svc.ingest(ERP, ref, "one-more-refund", batch(event(2, 5, "cross-month", refund=True)))
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, current, "stale-carry", confirm(view))
        ready = svc.get(CONTROLLER, current)
        assert ready.book.version == view.book.version and ready.carry_events == 2
        svc.close(CONTROLLER, current, "close-september", confirm(ready))
        assert svc.closing(CONTROLLER, current, 1).snapshot.expected_close_cents == 695
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, ref, "too-late", batch(event(2, 3, "later", refund=True)))
        assert svc.get(MAKER, ref).book.late_refunds == 305
        assert svc.closing(CONTROLLER, ref, 1) == saved


def test_partial_reset_reloads_sales_only_before_the_first_posting() -> None:
    with exports(1003) as case:
        svc, ref = open_book(case), case.report
        book = svc.get(CONTROLLER, ref).book
        reset = LoadOrders(expected_version=book.version, export_id=book.export_id)
        step = svc.reset(MAKER, ref, "reset-data-1", reset)
        partial = svc.get(MAKER, ref).book
        assert partial.state == "RESETTING" and partial.orders == 3 and partial.gross == 3600
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, ref, "too-early", batch(*mirrored(3)))
        resume = reset.model_copy(update={"expected_version": step.entity_version})
        with pytest.raises(EntityConflictError):
            svc.load(MAKER, ref, "busy-reset", resume)
        result = svc.reset(MAKER, ref, "reset-data-2", resume)
        assert not svc.positions(MAKER, ref, "OPEN") and svc.get(MAKER, ref).book.gross == 0
        for page in range(2):
            command = LoadOrders(expected_version=result.entity_version, export_id=book.export_id)
            result = svc.load(MAKER, ref, f"resume-{page:03}", command)
            assert svc.load(MAKER, ref, f"resume-{page:03}", command).replayed
        assert svc.get(MAKER, ref).book.orders == 1003


def test_pinned_facts_require_both_edition_ids_after_a_published_correction() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        svc.ingest(ERP, ref, "ingest-payment", batch(*mirrored(3)))
        old = confirm(svc.get(MAKER, ref))
        ticket = case.core.prepare(ref)
        case.core.accept(ticket)
        assert JobService(case.factory).tick()
        case.core.release(ticket)
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "old-report", old)
        live = svc.get(CONTROLLER, ref)
        assert live.current_edition != live.book.edition_id
        svc.close(CONTROLLER, ref, "acknowledge-change", confirm(live))
        snapshot = svc.closing(MAKER, ref, 1).snapshot
        assert (
            snapshot.current_edition == live.current_edition
            and snapshot.book.edition_id == old.expected_edition
        )


def test_finance_role_does_not_override_live_row_or_column_grants() -> None:
    with exports(1) as case:
        service = FinanceService(case.factory, lambda: case.cipher)
        file = sales(case)
        with pytest.raises(AuthorizationDeniedError):
            service.start(
                staff("someone", "report-exporter", "finance-analyst"),
                "not-owner",
                StartBook(export_id=file),
            )
        ref = service.start(MAKER, "owner-start", StartBook(export_id=file)).entity_id
        for p in (
            person("west", "west-reader", "report-exporter", "finance-analyst"),
            person("else", "finance-controller", "east-reader", "report-exporter", company="other"),
            staff("reader", "report-exporter"),
            staff("writer", "finance-analyst"),
        ):
            with pytest.raises(AuthorizationDeniedError):
                service.get(p, ref)
        with case.factory() as tx:
            grant = tx.rbac_policies.get_by_id("east")
            tx.rbac_policies.upsert(
                grant.model_copy(update={"denied_columns": ("order_id",)}),
                audit=audit("withdraw_detail"),
            )
            tx.commit()
        with pytest.raises(AuthorizationDeniedError):
            service.get(CONTROLLER, ref)
        with pytest.raises(AuthorizationDeniedError):
            service.load(MAKER, ref, "cannot-load", LoadOrders(expected_version=1, export_id=file))
        with pytest.raises(AuthorizationDeniedError):
            service.ingest(ERP, ref, "no-write", batch(*mirrored(3)))


def test_bulk_compare_and_swap_rolls_back_on_one_stale_position() -> None:
    with exports(2) as case:
        svc, ref = open_book(case), case.report
        a, b = svc.positions(MAKER, ref, "OPEN")
        with pytest.raises(EntityConflictError):
            with case.factory() as tx:
                tx.records.save_many([a.advance(payments=1), b.advance().advance()])
                tx.commit()
        with case.factory() as tx:
            assert tx.records.lookup(Position, [a.record_id, b.record_id]) == {
                a.record_id: a,
                b.record_id: b,
            }
            with pytest.raises(PersistenceError):
                tx.records.lookup(Position, [a.record_id] * 201)


def test_business_dates_cents_and_payload_bounds() -> None:
    valid = event(3, 1200, "transfer").model_dump()
    for invalid in (True, 0, 1.0, "1", -1, 10**16 + 1):
        with pytest.raises(ValidationError):
            Payment.model_validate(valid | {"amount_cents": invalid})
    with pytest.raises(ValidationError):
        Payment.model_validate(valid | {"occurred_at": "2026-09-01T00:00:00"})
    boundary = Payment.model_validate(valid | {"occurred_at": "2026-08-31T16:00:00Z"})
    assert occurrence(boundary) == "2026-09"
    with pytest.raises(ValidationError):
        batch(*([boundary] * 201))
    assert classify(True, 100, 0, 100, 101, 1) == "EXCESS_REFUND"
    with exports(1) as case:
        svc = open_book(case)
        with pytest.raises(ScopeValidationError):
            svc.ingest(ERP, case.report, "prior-period", batch(event(3, 1200, "prior", month=8)))
        with pytest.raises(ScopeValidationError):
            svc.ingest(ERP, case.report, "next-period", batch(event(3, 1200, "next", month=10)))
        assert svc.get(CONTROLLER, case.report).book.events == 0
