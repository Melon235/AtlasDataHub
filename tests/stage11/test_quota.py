"""Durable two-owner token accounting, fair dispatch, and worker recovery."""

from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import pytest
from pydantic import ValidationError

from services.control_plane.repositories.errors import (
    EntityConflictError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.quota import (
    ChangeLimits,
    Charge,
    Limits,
    Reconcile,
    UsageAccount,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.quota import QuotaDenied, QuotaService
from tests.stage8.test_access import READER, person
from tests.unit.test_data_mcp_concurrency import Harness

ADMIN = person("billing", "platform-admin")
EAST = person("east-2")
WEST = person("west").model_copy(update={"roles": ("department:west",)})
DEFAULT = Limits(user_tokens=100, department_tokens=150, queue_seconds=20)


def service(limits: Limits = DEFAULT) -> QuotaService:
    s = QuotaService(Harness().uow)
    s.configure(ADMIN, "policy-key", ChangeLimits(expected_version=0, limits=limits))
    return s


def reserve(
    s: QuotaService, p: Principal = READER, amount: int = 60, trace: str | None = None
) -> Charge:
    return s.reserve(p, trace or uuid4().hex, "PLAN", "internal", amount)


def test_policy_requires_tenant_authority_and_versioned_replay() -> None:
    s = QuotaService(Harness().uow)
    with pytest.raises(QuotaDenied, match="UNCONFIGURED"):
        reserve(s)
    body = ChangeLimits(expected_version=0, limits=DEFAULT)
    for p in (
        READER,
        ADMIN.model_copy(update={"tenant_id": None}),
        ADMIN.model_copy(update={"authorized_domains": ()}),
    ):
        with pytest.raises(AuthorizationDeniedError):
            s.configure(p, "policy-key", body)
    s.configure(ADMIN, "policy-key", body)
    assert s.configure(ADMIN, "policy-key", body).replayed
    with pytest.raises(EntityConflictError):
        s.configure(ADMIN, "stale-key", body)
    off = ChangeLimits(expected_version=1, limits=DEFAULT.model_copy(update={"enabled": False}))
    with pytest.raises(IdempotencyConflictError):
        s.configure(ADMIN, "policy-key", off)
    held = reserve(s)
    s.configure(ADMIN, "policy-revise", off)
    with pytest.raises(QuotaDenied, match="POLICY_CHANGED"):
        s.start(READER, held.record_id)
    with pytest.raises(QuotaDenied, match="DISABLED"):
        reserve(s)
    assert s.usage(READER).user_held == 0
    assert s.usage(READER).running == 0
    assert s.policy(ADMIN).version == 2
    assert s.revision(ADMIN, 1).limits == DEFAULT
    assert not s.revision(ADMIN, 2).limits.enabled
    with pytest.raises(AuthorizationDeniedError):
        s.revision(READER, 1)
    with pytest.raises(ValidationError):
        Limits(user_tokens=100, department_tokens=80)
    with pytest.raises(ValidationError):
        Limits(user_tokens=100, department_tokens=500, user_slots=10)
    for p in (person("other", "department:west"), READER.model_copy(update={"roles": ()})):
        with pytest.raises(AuthorizationDeniedError):
            reserve(s, p)


def test_holds_are_atomic_accounted_once_and_cannot_cross_tenants() -> None:
    s = service()
    first = reserve(s, trace="round")
    with pytest.raises(IdempotencyConflictError):
        reserve(s, trace="round")
    with pytest.raises(QuotaDenied, match="USER_BUDGET"):
        reserve(s)
    with pytest.raises(QuotaDenied, match="DEPARTMENT_BUDGET"):
        reserve(s, EAST, 91)
    assert s.usage(EAST).user_held == 0 and s.usage(EAST).department_held == 60
    other = person(READER.principal_id, company="other")
    assert not s.history(other) and not s.history(EAST)[0].actual
    with pytest.raises(AuthorizationDeniedError):
        s.start(other, first.record_id)
    with pytest.raises(AuthorizationDeniedError):
        s.finish(EAST, first.record_id)
    with pytest.raises(EntityConflictError):
        s.finish(READER, first.record_id, 4)
    assert s.start(READER, first.record_id)
    with pytest.raises(EntityConflictError):
        s.start(READER, first.record_id)
    receipt = s.finish(READER, first.record_id, 17)
    assert receipt.state == "SETTLED" and s.finish(READER, first.record_id, 17) == receipt
    with pytest.raises(EntityConflictError):
        s.finish(READER, first.record_id, 18)
    assert s.usage(READER).user_spent == s.usage(EAST).department_spent == 17
    switched = READER.model_copy(update={"roles": WEST.roles})
    assert s.usage(switched).user_spent == 17 and s.usage(switched).department_spent == 0
    second = s.reserve(READER, "round", "ANSWER", "internal", 60)
    assert second.request_id == first.request_id and second.record_id != first.record_id
    assert s.start(READER, second.record_id)
    assert s.finish(READER, second.record_id, 87).reason == "OVERRUN"
    with pytest.raises(QuotaDenied, match="USER_BUDGET"):
        reserve(s, amount=1)
    assert s.usage(READER).user_spent == 104


def test_queue_skips_saturated_actor_and_round_robins_departments() -> None:
    s = service(
        Limits(
            user_tokens=500,
            department_tokens=700,
            user_slots=1,
            department_slots=2,
            tenant_slots=2,
            max_waiting=3,
        )
    )
    a = reserve(s)
    a2 = reserve(s)
    b = reserve(s, EAST)
    c = reserve(s, person("east-3"))
    west = reserve(s, WEST)
    assert (a.state, a2.state, b.state, c.state, west.state) == (
        "RESERVED",
        "WAITING",
        "RESERVED",
        "WAITING",
        "WAITING",
    )
    queue = s.dispatch(ADMIN)
    assert (queue.occupied, queue.waiting) == (2, 3)
    assert [(r.department, r.occupied, r.waiting) for r in queue.departments] == [
        ("east", 2, 2),
        ("west", 0, 1),
    ]
    with pytest.raises(AuthorizationDeniedError):
        s.dispatch(EAST)
    assert not s.start(WEST, west.record_id)
    with pytest.raises(QuotaDenied, match="QUEUE_FULL"):
        reserve(s, WEST)
    assert s.usage(WEST).user_held == 60 and s.usage(READER).department_held == 240
    assert s.finish(READER, a.record_id).state == "REFUNDED"
    assert s.start(WEST, west.record_id)
    assert not s.start(READER, a2.record_id)
    s.finish(EAST, b.record_id)
    assert s.start(READER, a2.record_id)
    assert not s.start(person("east-3"), c.record_id)
    s.finish(WEST, west.record_id, 4)
    assert s.start(person("east-3"), c.record_id)


def test_new_minute_restores_rate_but_keeps_daily_spend_and_old_day_settlement() -> None:
    s = service(DEFAULT.model_copy(update={"user_rpm": 1, "department_rpm": 2}))
    stamp = datetime(2026, 9, 30, 23, 58, 10, tzinfo=UTC)
    with patch.object(MemoryRecords, "now", return_value=stamp):
        a = reserve(s)
        assert s.start(READER, a.record_id)
        s.finish(READER, a.record_id, 5)
        with pytest.raises(QuotaDenied, match="USER_RATE"):
            reserve(s)
        b = reserve(s, EAST)
        s.finish(EAST, b.record_id)
        with pytest.raises(QuotaDenied, match="DEPARTMENT_RATE"):
            reserve(s, person("east-3"))
    with patch.object(MemoryRecords, "now", return_value=stamp + timedelta(minutes=1)):
        held = reserve(s)
        assert s.start(READER, held.record_id)
        assert s.usage(READER).user_spent == 5
    with patch.object(MemoryRecords, "now", return_value=stamp + timedelta(minutes=2)):
        new = reserve(s)
        assert s.finish(READER, held.record_id, 20).state == "SETTLED"
        assert new.user_account != held.user_account
        view = s.usage(READER)
        assert view.period == "2026-10-01" and view.user_held == 60 and view.user_spent == 0
        with s.factory() as tx:
            old = tx.records.get(UsageAccount, held.user_account)
            assert (old.held, old.spent) == (0, 25)


def test_worker_reaps_abandoned_calls_and_reconciliation_moves_exactly_one_hold() -> None:
    s = service(DEFAULT.model_copy(update={"user_tokens": 150}))
    live = reserve(s)
    assert s.start(READER, live.record_id)
    waiting = reserve(s)
    assert waiting.state == "WAITING"
    assert not s.reap_one()
    with patch.object(MemoryRecords, "now", return_value=live.created_at + timedelta(minutes=3)):
        assert s.reap_one() and s.reap_one() and not s.reap_one()
    usage = s.usage(READER)
    assert (usage.user_held, usage.department_held, usage.running, usage.waiting) == (60, 60, 0, 0)
    with pytest.raises(QuotaDenied, match="QUEUE_TIMEOUT"):
        s.start(READER, waiting.record_id)
    with pytest.raises(AuthorizationDeniedError):
        s.history(READER, unknown=True)
    (unknown,) = s.history(ADMIN, unknown=True)
    assert unknown.reason == "LEASE_EXPIRED" and unknown.record_id == live.record_id
    with pytest.raises(EntityConflictError):
        s.finish(READER, live.record_id, 11)
    amount = Reconcile(expected_version=unknown.version, actual=23, reference="provider receipt X3")
    for principal in (
        READER,
        person(READER.principal_id, "platform-admin"),
        person("other", "platform-admin", company="unrelated"),
    ):
        with pytest.raises(AuthorizationDeniedError):
            s.reconcile(principal, live.record_id, "receipt-key", amount)
    assert not s.reconcile(ADMIN, live.record_id, "receipt-key", amount).replayed
    assert s.reconcile(ADMIN, live.record_id, "receipt-key", amount).replayed
    with pytest.raises(EntityConflictError):
        s.reconcile(ADMIN, live.record_id, "another-key", amount)
    assert not s.history(ADMIN, unknown=True)
    usage = s.usage(READER)
    assert (usage.user_held, usage.department_held, usage.user_spent, usage.department_spent) == (
        0,
        0,
        23,
        23,
    )
    assert "receipt X3" not in str(s.history(READER))


def test_audit_failure_rolls_back_both_counters_and_queue() -> None:
    s = service()
    with patch("services.control_plane.services.quota.record", side_effect=PersistenceError):
        with pytest.raises(PersistenceError):
            reserve(s)
    assert not s.history(READER)
    assert s.usage(EAST).department_held == 0 and s.usage(READER).running == 0
    first = reserve(s)
    s.start(READER, first.record_id)
    with patch("services.control_plane.services.quota.record", side_effect=PersistenceError):
        with pytest.raises(PersistenceError):
            s.finish(READER, first.record_id, 40)
    assert s.history(READER)[0].state == "SENT"
    assert s.usage(READER).user_held == 60 and s.usage(READER).user_spent == 0


def test_concurrent_start_and_settlement_single_dispatch() -> None:
    s = service()
    ref = reserve(s).record_id
    gate = Barrier(16, timeout=10)

    def once(_: int) -> bool:
        gate.wait()
        try:
            return s.start(READER, ref)
        except EntityConflictError:
            return False

    with ThreadPoolExecutor(max_workers=16) as workers:
        assert sum(workers.map(once, range(16))) == 1
        assert (
            len({r.version for r in workers.map(lambda _: s.finish(READER, ref, 29), range(16))})
            == 1
        )
    assert s.usage(EAST).department_spent == 29 and s.usage(EAST).department_held == 0
