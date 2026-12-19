"""Control totals, segregation, fail-closed processing and corrective reissue."""

from datetime import UTC, datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from services.control_plane.repositories.errors import EntityConflictError, IdempotencyConflictError
from services.control_plane.schemas.deliveries import (
    ControlTotals,
    Declaration,
    PostedPart,
)
from services.control_plane.schemas.finance import LoadOrders, ReopenPeriod
from services.control_plane.services.delivery_digest import EMPTY, fold, stamp
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.errors import ScopeValidationError
from services.control_plane.services.finance_access import configured_sources
from tests.stage12.support import issue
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
)
from tests.stage17.support import BANK_ISSUER, ISSUER, SEAL, declaration, deliver, intake

FIRST = batch(*mirrored(3))
NET_ZERO = batch(event(6, 500, "unknown"), event(6, 500, "unknown-return", refund=True))


def test_canonical_part_order_and_utc() -> None:
    at = FIRST.entries[0].occurred_at.astimezone(timezone(timedelta(hours=8)))
    changed = FIRST.entries[0].model_copy(update={"occurred_at": at})
    assert stamp(1, FIRST) == stamp(1, batch(changed, FIRST.entries[1]))
    assert stamp(2, FIRST).digest != stamp(1, FIRST).digest
    assert stamp(1, FIRST).digest != stamp(1, batch(*reversed(FIRST.entries))).digest
    assert fold([]) == (EMPTY, ControlTotals())
    with pytest.raises(ScopeValidationError):
        stamp(1, batch(changed, changed))
    with pytest.raises(ScopeValidationError):
        fold([stamp(2, FIRST)])
    with pytest.raises(ValidationError):
        ControlTotals(payment_count=5, payments=1)
    with pytest.raises(ScopeValidationError):
        stamp(1, batch(event(3, 10**16, "high"), event(3, 1, "plus")))


def test_balanced_net_omission_blocks_close_before_and_during_posting() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        worker = DeliveryWorker(case.factory, max_parts=1)
        book = svc.get(MAKER, ref).book
        assert book.required_sources == ("ERP",)
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, ref, "no-direct-post", FIRST)
        plan = declaration(book, [FIRST, NET_ZERO])
        uid = api.declare(ISSUER, ref, "declare-0001", plan).entity_id
        assert api.declare(ISSUER, ref, "declare-0001", plan).replayed
        assert api.status(ERP, ref, uid).missing == (1, 2)
        request = LoadOrders(expected_version=book.version + 1, export_id=book.export_id)
        with pytest.raises(EntityConflictError):
            svc.reset(MAKER, ref, "no-reset", request)
        receipt = api.accept(ERP, ref, uid, 2, "part-two", NET_ZERO)
        assert api.accept(ERP, ref, uid, 2, "part-two", NET_ZERO).replayed
        assert api.accept(ERP, ref, uid, 2, "part-alias", NET_ZERO).entity_id == receipt.entity_id
        with pytest.raises(IdempotencyConflictError):
            api.accept(ERP, ref, uid, 2, "part-other", FIRST)
        assert api.status(ISSUER, ref, uid, 1, 1).missing == (1,)
        with pytest.raises(EntityConflictError):
            api.seal(ISSUER, ref, uid, "invalid-seal", SEAL)
        assert not worker.tick()
        api.accept(ERP, ref, uid, 1, "part-one", FIRST)
        api.seal(ISSUER, ref, uid, "seal-valid", SEAL)
        assert api.seal(ISSUER, ref, uid, "seal-valid", SEAL).replayed
        assert worker.tick()
        partial = svc.get(CONTROLLER, ref)
        assert partial.book.unresolved == 0 and partial.book.events == 2
        assert partial.expected_close_cents == partial.book.payments - partial.book.returned == 1000
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "premature", confirm(partial))
        assert DeliveryWorker(case.factory).tick() and not worker.tick()
        complete = svc.get(CONTROLLER, ref)
        assert complete.book.events == 4 and complete.book.unresolved == 1
        row = svc.order(MAKER, ref, 6)
        assert row.difference == "MISSING_ORDER"
        adjust(svc, row)
        expected = confirm(svc.get(CONTROLLER, ref))
        with pytest.raises(EntityConflictError):
            svc.close(
                CONTROLLER,
                ref,
                "no-delivery",
                expected.model_copy(update={"expected_deliveries": ()}),
            )
        svc.close(CONTROLLER, ref, "final-close", expected)
        receipt1 = svc.closing(MAKER, ref, 1)
        assert receipt1.snapshot.book.deliveries[0].digest == plan.digest
        assert api.status(MAKER, ref, uid).delivery.state == "POSTED"
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, ref, "late-early", batch(event(3, 10, "too-early", refund=True)))
        with pytest.raises(EntityConflictError):
            svc.ingest(ERP, ref, "late-payment", FIRST)
        late = batch(event(3, 10, "new-return", refund=True, month=10))
        svc.ingest(ERP, ref, "late-refund", late)
        svc.ingest(ERP, ref, "late-repeat", late)
        assert svc.get(MAKER, ref).book.late_refunds == 10
        assert receipt1 == svc.closing(MAKER, ref, 1)


def test_blocked_duplicate_replaced_from_posted_prefix_and_reopening() -> None:
    with exports(2) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        worker = DeliveryWorker(case.factory)
        uid = deliver(api, svc.get(MAKER, ref).book, FIRST, FIRST)
        assert worker.tick() and worker.tick() and not worker.tick()
        prior = api.status(MAKER, ref, uid).delivery
        assert prior.state == "BLOCKED" and prior.failure == "CONFLICT" and prior.processed == 1
        book = svc.get(MAKER, ref).book
        assert book.events == 2 and book.unresolved == 1
        second = batch(*mirrored(6))
        plan = declaration(book, [FIRST, second], previous=prior)
        # The replacement must be achievable by appending to the posted
        # prefix. Neither a lower amount nor new money without new events works.
        for i, totals in enumerate(
            (
                ControlTotals(payments=100, payment_count=2, returned=400, refund_count=2),
                ControlTotals(payments=1201, payment_count=1, returned=400, refund_count=2),
                prior.posted,
            )
        ):
            with pytest.raises(EntityConflictError):
                api.declare(
                    ISSUER, ref, f"impossible-{i}", plan.model_copy(update={"expected": totals})
                )
            assert api.status(MAKER, ref, uid).delivery == prior
        replacement = api.declare(ISSUER, ref, "replacement", plan).entity_id
        assert api.status(MAKER, ref, uid).delivery.state == "SUPERSEDED"
        assert api.status(MAKER, ref, replacement).missing == (2,)
        assert api.receipt(MAKER, ref, replacement, 1).delivery_id == uid
        with pytest.raises(EntityConflictError):
            api.receipt(MAKER, ref, uid, 2)
        with pytest.raises(ScopeValidationError):
            api.accept(ERP, ref, replacement, 1, "overwrite", second)
        with pytest.raises(EntityConflictError):
            api.accept(ERP, ref, uid, 2, "for-stale", second)
        api.accept(ERP, ref, replacement, 2, "for-valid", second)
        api.seal(ISSUER, ref, replacement, "approve-next", SEAL)
        assert worker.tick() and not worker.tick()
        svc.close(CONTROLLER, ref, "close-once", confirm(svc.get(MAKER, ref)))
        original = svc.closing(MAKER, ref, 1)
        assert original.snapshot.book.events == 4
        with case.factory() as tx:
            receipts = tx.records.page(PostedPart, {"book_id": ref})
            assert {(r.ordinal, r.delivery_id) for r in receipts} == {(1, uid), (2, replacement)}
        reopen = svc.reopen(
            MAKER,
            ref,
            "review-supplement",
            ReopenPeriod(expected_version=original.snapshot.book.version, reason="漏记上游冲退"),
        )
        svc.review_reopen(CONTROLLER, ref, reopen.entity_id, "approved-reopen", APPROVE)
        supplement = batch(event(3, 30, "new-correction", refund=True))
        active = api.status(MAKER, ref, replacement).delivery
        next_plan = declaration(
            svc.get(MAKER, ref).book, [FIRST, second, supplement], previous=active
        )
        new = api.declare(ISSUER, ref, "supplement", next_plan).entity_id
        api.accept(ERP, ref, new, 3, "append-only", supplement)
        api.seal(ISSUER, ref, new, "seal-supplement", SEAL)
        assert worker.tick()
        adjust(svc, svc.order(MAKER, ref, 3), "SETTLEMENT")
        svc.close(CONTROLLER, ref, "close-again", confirm(svc.get(MAKER, ref)))
        assert svc.closing(MAKER, ref, 2).snapshot.expected_close_cents == 1970
        assert svc.closing(MAKER, ref, 1) == original


def test_control_values_and_digest_checked_before_posting() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        plan = declaration(svc.get(MAKER, ref).book, [FIRST])
        for diff in (
            {"parts": 20001},
            {"parts": 3},
            {"revision": 2},
            {"parts": True},
            {"cutoff": "2026-10-01"},
        ):
            with pytest.raises(ValidationError):
                Declaration.model_validate(plan.model_dump() | diff)
        for mismatch in (
            {"edition_id": "f" * 64},
            {"period": "2026-08"},
            {"cutoff": datetime(2026, 9, 1, tzinfo=UTC)},
            {"cutoff": datetime.now(UTC) + timedelta(days=1)},
        ):
            with pytest.raises(EntityConflictError):
                api.declare(ISSUER, ref, "invalid-plan", plan.model_copy(update=mismatch))
        uid = api.declare(ISSUER, ref, "valid-plan", plan).entity_id
        same_net = batch(event(3, 1300, "new"), event(3, 300, "new-return", refund=True))
        api.accept(ERP, ref, uid, 1, "wrong-content", same_net)
        with pytest.raises(EntityConflictError):
            api.seal(ISSUER, ref, uid, "unverified", SEAL)
        prior = api.status(MAKER, ref, uid).delivery
        wrong = declaration(svc.get(MAKER, ref).book, [FIRST], previous=prior)
        changed = wrong.model_copy(update={"expected": stamp(1, same_net).totals})
        uid = api.declare(ISSUER, ref, "bad-total", changed).entity_id
        api.accept(ERP, ref, uid, 1, "valid-content", FIRST)
        with pytest.raises(EntityConflictError):
            api.seal(ISSUER, ref, uid, "unbalanced", SEAL)
        assert not DeliveryWorker(case.factory).tick()
        assert svc.get(MAKER, ref).book.events == 0


def test_two_sources_need_explicit_empty_bank_and_frozen_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ATLAS_SETTLEMENT_SOURCES", "")
    with pytest.raises(ValueError):
        configured_sources()
    monkeypatch.setenv("ATLAS_SETTLEMENT_SOURCES", "ERP,BANK")
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        monkeypatch.setenv("ATLAS_SETTLEMENT_SOURCES", "ERP")
        deliver(api, svc.get(MAKER, ref).book, FIRST)
        assert DeliveryWorker(case.factory).tick()
        prior = svc.get(MAKER, ref)
        assert prior.book.required_sources == ("BANK", "ERP")
        with pytest.raises(EntityConflictError):
            svc.close(CONTROLLER, ref, "missing-bank", confirm(prior))
        issue(case.factory, BANK_ISSUER)
        uid = api.declare(
            BANK_ISSUER, ref, "empty-bank", declaration(prior.book, [], source="BANK")
        ).entity_id
        api.seal(BANK_ISSUER, ref, uid, "nothing-due", SEAL)
        svc.close(CONTROLLER, ref, "both-sources", confirm(svc.get(MAKER, ref)))
        heads = svc.closing(MAKER, ref, 1).snapshot.book.deliveries
        assert {h.source for h in heads} == {"BANK", "ERP"}
