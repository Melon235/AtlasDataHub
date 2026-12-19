"""A transaction may amortize a policy decision only inside one immutable scope."""

from unittest.mock import patch

import pytest
from pydantic import ValidationError

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.schemas.contracts import FrozenContractModel
from services.control_plane.schemas.deliveries import PostedPart
from services.control_plane.schemas.operations import AccountAuthority
from services.control_plane.services import delivery_work
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.transactions import account_key, identity
from tests.stage10.fixtures import staff
from tests.stage12.support import issue
from tests.stage13.support import exports
from tests.stage15.support import CONTROLLER, ERP, MAKER, batch, mirrored, open_book
from tests.stage17.support import ISSUER, SEAL, declaration, deliver, intake

PARTS = tuple(batch(*mirrored(i * 3)) for i in range(1, 6))


def test_group_has_one_atomic_checkpoint_and_a_receipt_per_part() -> None:
    with exports(5) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        before = svc.get(CONTROLLER, ref).book
        uid = deliver(api, before, *PARTS)
        worker = DeliveryWorker(case.factory)
        ready = svc.get(MAKER, ref).book
        with patch.object(delivery_work, "monotonic", return_value=1):
            assert worker.tick()
        head = api.status(MAKER, ref, uid).delivery
        posted = svc.get(MAKER, ref).book
        assert head.state == "READY" and head.processed == 4 and head.version == 3
        assert posted.events == 8 and posted.version == ready.version + 4
        receipts = [api.receipt(MAKER, ref, uid, i) for i in range(1, 5)]
        assert [r.book_version for r in receipts] == list(
            range(ready.version + 1, posted.version + 1)
        )
        assert receipts[-1].prefix == head.prefix
        assert worker.tick() and not worker.tick()
        assert api.status(MAKER, ref, uid).delivery.posted.events == 10
        assert svc.get(MAKER, ref).book.unresolved == 0


def test_group_defers_after_deadline_and_does_not_share_a_changed_authority() -> None:
    with exports(3) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        other = staff("shift-two", "report-exporter", "settlement:erp")
        issue(case.factory, other)
        uid = api.declare(
            ISSUER, ref, "register-shifts", declaration(svc.get(MAKER, ref).book, PARTS[:3])
        ).entity_id
        for i, sender in enumerate((ERP, ERP, other), 1):
            api.accept(sender, ref, uid, i, f"shift-part-{i}", PARTS[i - 1])
        api.seal(ISSUER, ref, uid, "seal-shifts", SEAL)
        worker = DeliveryWorker(case.factory)
        with patch.object(delivery_work, "monotonic", side_effect=[1, 1.5]):
            assert worker.tick()
        assert api.status(MAKER, ref, uid).delivery.processed == 1
        with case.factory() as tx:
            grant = tx.records.get(AccountAuthority, account_key(other))
            tx.records.save(grant.advance(enabled=False))
            tx.commit()
        assert worker.tick()
        assert api.status(MAKER, ref, uid).delivery.processed == 2
        assert worker.tick() and not worker.tick()
        state = api.status(MAKER, ref, uid).delivery
        assert state.processed == 2 and state.failure == "AUTHORITY"
        assert svc.get(MAKER, ref).book.events == 4


def test_late_group_failure_rolls_back_then_replays_only_valid_prefix() -> None:
    with exports(3) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        # A duplicate in part 2 must not leave its other, fresh event committed.
        bad = batch(PARTS[2].entries[0], PARTS[0].entries[1])
        uid = deliver(api, svc.get(MAKER, ref).book, PARTS[0], bad, PARTS[1])
        worker = DeliveryWorker(case.factory)
        with patch.object(delivery_work, "monotonic", return_value=1):
            assert worker.tick()
        assert api.status(MAKER, ref, uid).delivery.processed == 1
        assert worker.tick() and not worker.tick()
        blocked = api.status(MAKER, ref, uid).delivery
        assert blocked.failure == "CONFLICT" and blocked.processed == 1
        assert svc.order(MAKER, ref, 9).payments == 0
        assert len(svc.postings(MAKER, ref)) == 2
        with case.factory() as tx:
            assert len(tx.records.page(PostedPart, {"book_id": ref})) == 1


def test_tenant_contention_skips_siblings_and_never_trusts_a_scheduling_hint() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        book = svc.get(MAKER, ref).book
        uid = deliver(api, book, PARTS[0])
        worker = DeliveryWorker(case.factory)
        queue = [
            ("other", "e" * 64, "c" * 64),
            ("other", "d" * 64, "b" * 64),
            (book.tenant, ref, uid),
        ]
        with (
            patch.object(MemoryRecords, "delivery_candidates", return_value=queue),
            patch.object(delivery_work, "try_enter", side_effect=(False, True, True)) as attempts,
        ):
            assert worker.tick()
            assert [c.args[1] for c in attempts.call_args_list] == [
                identity("settlement-admission", "other"),
                identity("settlement-admission", book.tenant),
                ref,
            ]
        with patch.object(
            MemoryRecords, "delivery_candidates", return_value=[(book.tenant, ref, uid)]
        ):
            assert not worker.tick()
        assert svc.get(MAKER, ref).book.events == 2


def test_group_failure_before_commit_leaves_no_effects_or_cursor() -> None:
    with exports(2) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        uid = deliver(api, svc.get(MAKER, ref).book, *PARTS[:2])
        worker = DeliveryWorker(case.factory, admission="book")
        with (
            patch.object(delivery_work, "monotonic", return_value=0),
            patch.object(delivery_work, "audit", side_effect=("first", PersistenceError)),
        ):
            with pytest.raises(PersistenceError):
                worker.tick()
        assert api.status(MAKER, ref, uid).delivery.processed == 0
        assert not svc.postings(MAKER, ref)
        assert worker.tick()
        assert svc.get(MAKER, ref).book.events == 4


def test_invalid_group_limits_rejected() -> None:
    with exports(1) as case:
        for invalid in (0, 5, True):
            with pytest.raises(ValueError):
                DeliveryWorker(case.factory, max_parts=invalid)


def test_unicode_fast_path_preserves_nested_rejections() -> None:
    class Wrapper(FrozenContractModel):
        words: dict[str, tuple[str, ...]]

    sample: dict[str, tuple[str, ...]] = {"合规": ("valid", "é", "🧾")}
    assert Wrapper(words=sample).words == sample
    for char in ("\x00", "\ud800", "\udfff"):
        for source in ({char: ("x",)}, {"valid": ("ok", "x" + char)}):
            with pytest.raises(ValidationError):
                Wrapper.model_validate({"words": source})
