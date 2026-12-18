"""Tenant-scoped AI admission, leases, usage accounting and reconciliation."""

import random
import time
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import TypeVar

from services.control_plane.repositories.errors import (
    EntityConflictError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.quota import (
    ChangeLimits,
    Charge,
    ChargeView,
    DispatchCounts,
    DispatchQueue,
    DispatchView,
    Phase,
    QuotaPolicy,
    QuotaRevision,
    Reconcile,
    UsageSummary,
)
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.capacity import Capacity, CapacityExceeded
from services.control_plane.services.commands import command, department, tenant
from services.control_plane.services.dispatch import pick, remove
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.ledger import (
    accounts,
    elapsed,
    hold,
    record,
    refusal,
    schedule,
    settle,
    slot_for,
)
from services.control_plane.services.transactions import Factory, account_key, atomic, identity

Verify = Callable[[ControlPlaneUnitOfWork], None]
T = TypeVar("T")


class _Contended(Exception):
    pass


def _gate_key(org: str) -> int:
    return int(identity("ai-ledger", org)[:15], 16)


class QuotaDenied(Exception):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _authorize(tx: ControlPlaneUnitOfWork, p: Principal, *, admin: bool = False) -> str:
    org = tenant(p)
    if not p.authorized_domains or (admin and "platform-admin" not in p.roles):
        raise AuthorizationDeniedError
    tx.domains.get_domain_epochs(p.authorized_domains)
    if any(not tx.domains.get_by_id(d).is_active for d in p.authorized_domains):
        raise AuthorizationDeniedError
    return org


def _policy(tx: ControlPlaneUnitOfWork, org: str) -> QuotaPolicy:
    policy = tx.records.find(QuotaPolicy, org)
    if policy is None:
        raise QuotaDenied("UNCONFIGURED")
    return policy


def _owned(tx: ControlPlaneUnitOfWork, p: Principal, ref: str) -> Charge:
    charge = tx.records.get(Charge, ref)
    if (charge.tenant, charge.owner, charge.department) != (
        tenant(p),
        account_key(p),
        department(p),
    ):
        raise AuthorizationDeniedError
    return charge


def _close(
    tx: ControlPlaneUnitOfWork,
    p: Principal | None,
    charge: Charge,
    now: datetime,
    actual: int | None,
    reason: str,
) -> Charge:
    if charge.state not in ("SENT", "RESERVED", "WAITING"):
        if (charge.state == "SETTLED" and charge.actual == actual) or (
            charge.state in ("REFUNDED", "UNKNOWN") and actual is None
        ):
            return charge
        raise EntityConflictError
    sent = charge.state == "SENT"
    if actual is not None and (not sent or type(actual) is not int or not 1 <= actual <= 10**9):
        raise EntityConflictError
    q = tx.records.get(DispatchQueue, charge.tenant)
    if slot_for(charge) not in (q.running if charge.state != "WAITING" else q.waiting):
        raise PersistenceError("Invalid dispatch state")
    q = remove(q, charge.record_id)
    if sent and actual is None:
        updated = charge.advance(
            state="UNKNOWN",
            reason=reason,
            updated_at=now,
            provider_ms=elapsed(charge.updated_at, now),
        )
    elif sent and actual is not None:
        settle(tx, charge, actual)
        updated = charge.advance(
            state="SETTLED",
            reason="OVERRUN" if actual > charge.planned else "",
            actual=actual,
            updated_at=now,
            provider_ms=elapsed(charge.updated_at, now),
        )
    else:
        settle(tx, charge, 0)
        updated = charge.advance(
            state="REFUNDED", reason=reason, updated_at=now, wait_ms=elapsed(charge.created_at, now)
        )
    tx.records.save(updated)
    schedule(tx, q, _policy(tx, charge.tenant).limits, now)
    record(tx, p, updated)
    return updated


class QuotaService:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory
        # Keep local waiters out of the connection pool. Stripes bound memory use.
        self._gates = tuple(Capacity(1, wait_seconds=3) for _ in range(32))

    def _retry_gate(self, operation: Callable[[ControlPlaneUnitOfWork], T]) -> T:
        deadline = time.monotonic() + 3
        backoff = 0.002
        while True:
            try:
                return atomic(self.factory, operation)
            except _Contended:
                if time.monotonic() >= deadline:
                    raise QuotaDenied("BUSY") from None
                time.sleep(random.uniform(backoff / 2, backoff))
                backoff = min(0.03, backoff * 2)

    def _write(self, p: Principal, operation: Callable[[ControlPlaneUnitOfWork], T]) -> T:
        key = _gate_key(tenant(p))

        def guarded(tx: ControlPlaneUnitOfWork) -> T:
            if not tx.records.try_gate(key):
                raise _Contended
            return operation(tx)

        try:
            with self._gates[key % len(self._gates)].admit():
                return self._retry_gate(guarded)
        except CapacityExceeded:
            raise QuotaDenied("BUSY") from None

    def configure(self, p: Principal, key: str, body: ChangeLimits) -> CommandResult:
        def apply(tx: ControlPlaneUnitOfWork) -> CommandResult:
            org = _authorize(tx, p, admin=True)

            def change(_: str) -> QuotaPolicy:
                current = tx.records.find(QuotaPolicy, org)
                if (current.version if current else 0) != body.expected_version:
                    raise EntityConflictError
                if current:
                    policy = current.advance(limits=body.limits)
                    tx.records.save(policy)
                else:
                    policy = QuotaPolicy(record_id=org, limits=body.limits)
                    tx.records.add(policy)
                    tx.records.add(DispatchQueue(record_id=org))
                tx.records.add(
                    QuotaRevision(
                        record_id=identity(org, policy.version),
                        tenant=org,
                        policy_version=policy.version,
                        limits=body.limits,
                        actor=account_key(p),
                        applied_at=tx.records.now(),
                    )
                )
                return policy

            return command(
                tx,
                p,
                "ai_quota_policy",
                key,
                body.model_dump(mode="json"),
                p.authorized_domains,
                change,
            )

        return self._write(p, apply)

    def policy(self, p: Principal) -> QuotaPolicy:
        with self.factory() as tx:
            tx.set_read_only()
            return _policy(tx, _authorize(tx, p, admin=True))

    def revision(self, p: Principal, version: int) -> QuotaRevision:
        with self.factory() as tx:
            tx.set_read_only()
            org = _authorize(tx, p, admin=True)
            return tx.records.get(QuotaRevision, identity(org, version))

    def dispatch(self, p: Principal) -> DispatchView:
        with self.factory() as tx:
            tx.set_read_only()
            org = _authorize(tx, p, admin=True)
            policy = _policy(tx, org)
            q = tx.records.get(DispatchQueue, org)
            occupied = Counter(slot.department for slot in q.running)
            waiting = Counter(slot.department for slot in q.waiting)
            return DispatchView(
                policy_version=policy.version,
                enabled=policy.limits.enabled,
                occupied=len(q.running),
                waiting=len(q.waiting),
                capacity=policy.limits.tenant_slots,
                max_waiting=policy.limits.max_waiting,
                departments=tuple(
                    DispatchCounts(department=d, occupied=occupied[d], waiting=waiting[d])
                    for d in sorted(occupied.keys() | waiting.keys())
                ),
            )

    def usage(self, p: Principal) -> UsageSummary:
        with self.factory() as tx:
            tx.set_read_only()
            org = _authorize(tx, p)
            policy = _policy(tx, org)
            now = tx.records.now()
            minute = int(now.timestamp()) // 60
            user, dept = accounts(tx, p, now)
            q = tx.records.get(DispatchQueue, org)
            key = account_key(p)
            return UsageSummary(
                period=user.period,
                version=policy.version,
                user_spent=user.spent,
                user_held=user.held,
                user_limit=policy.limits.user_tokens,
                user_calls=user.calls if user.minute == minute else 0,
                user_rpm=policy.limits.user_rpm,
                department_spent=dept.spent,
                department_held=dept.held,
                department_limit=policy.limits.department_tokens,
                department_calls=dept.calls if dept.minute == minute else 0,
                department_rpm=policy.limits.department_rpm,
                running=sum(slot.owner == key for slot in q.running),
                waiting=sum(slot.owner == key for slot in q.waiting),
                enabled=policy.limits.enabled,
            )

    def history(
        self, p: Principal, *, unknown: bool = False, after: str = ""
    ) -> tuple[ChargeView, ...]:
        with self.factory() as tx:
            tx.set_read_only()
            org = _authorize(tx, p, admin=unknown)
            filters = {"tenant": org}
            if unknown:
                filters["state"] = "UNKNOWN"
            else:
                filters["owner"] = account_key(p)
            return tuple(
                ChargeView.model_validate(c.model_dump(include=set(ChargeView.model_fields)))
                for c in tx.records.page(Charge, filters, after=after)
            )

    def reserve(self, p: Principal, trace: str, phase: Phase, model: str, planned: int) -> Charge:
        def apply(tx: ControlPlaneUnitOfWork) -> Charge:
            org = _authorize(tx, p)
            owner, dept = account_key(p), department(p)
            policy = _policy(tx, org)
            limits = policy.limits
            request_id = identity(owner, trace)
            ref = identity(request_id, phase)
            if tx.records.find(Charge, ref):
                raise IdempotencyConflictError
            now = tx.records.now()
            rows = accounts(tx, p, now)
            charge = Charge(
                record_id=ref,
                tenant=org,
                owner=owner,
                department=dept,
                user_account=rows[0].record_id,
                department_account=rows[1].record_id,
                request_id=request_id,
                phase=phase,
                model=model,
                state="WAITING",
                planned=planned,
                policy_version=policy.version,
                created_at=now,
                updated_at=now,
                ready_at=now + timedelta(seconds=limits.queue_seconds),
            )
            reason = refusal(rows, limits, planned, now) if limits.enabled else "DISABLED"
            q = tx.records.get(DispatchQueue, org)
            extra = slot_for(charge)
            q = q.model_copy(update={"waiting": (*q.waiting, extra)})
            if not reason and len(q.waiting) > limits.max_waiting and pick(q, limits) != extra:
                reason = "QUEUE_FULL"
            if reason:
                rejected = charge.model_copy(update={"state": "REJECTED", "reason": reason})
                tx.records.add(rejected)
                record(tx, p, rejected)
                return rejected
            hold(tx, rows, charge)
            tx.records.add(charge)
            schedule(tx, q, limits, now)
            current = tx.records.get(Charge, ref)
            record(tx, p, current)
            return current

        result = self._write(p, apply)
        if result.state == "REJECTED":
            raise QuotaDenied(result.reason)
        return result

    def start(self, p: Principal, ref: str, verify: Verify | None = None) -> bool:
        def apply(tx: ControlPlaneUnitOfWork) -> Charge:
            charge = _owned(tx, p, ref)
            if charge.state == "REFUNDED":
                return charge
            if charge.state not in ("RESERVED", "WAITING"):
                raise EntityConflictError
            policy = _policy(tx, charge.tenant)
            now = tx.records.now()
            if now >= charge.ready_at:
                return _close(tx, p, charge, now, None, "QUEUE_TIMEOUT")
            if not policy.limits.enabled or policy.version != charge.policy_version:
                return _close(tx, p, charge, now, None, "POLICY_CHANGED")
            if charge.state == "WAITING":
                return charge
            q = tx.records.get(DispatchQueue, charge.tenant)
            if slot_for(charge) not in q.running:
                raise PersistenceError("Missing dispatch grant")
            _authorize(tx, p)
            if verify is not None:
                verify(tx)
            now = tx.records.now()
            if now >= charge.ready_at:
                return _close(tx, p, charge, now, None, "QUEUE_TIMEOUT")
            sent = charge.advance(
                state="SENT",
                updated_at=now,
                wait_ms=elapsed(charge.created_at, now),
                ready_at=now + timedelta(seconds=90),
            )
            tx.records.save(sent)
            record(tx, p, sent)
            return sent

        result = self._write(p, apply)
        if result.state == "REFUNDED":
            raise QuotaDenied(result.reason)
        return result.state == "SENT"

    def finish(self, p: Principal, ref: str, actual: int | None = None) -> Charge:
        def apply(tx: ControlPlaneUnitOfWork) -> Charge:
            charge = _owned(tx, p, ref)
            return _close(
                tx,
                p,
                charge,
                tx.records.now(),
                actual,
                "USAGE_UNCONFIRMED" if charge.state == "SENT" else "CANCELLED",
            )

        try:
            return self._write(p, apply)
        except QuotaDenied:
            raise PersistenceError("Could not confirm model settlement") from None

    def reap_one(self) -> bool:
        def apply(tx: ControlPlaneUnitOfWork) -> bool:
            charge = tx.records.take_due(Charge)
            if charge is None:
                return False
            if not tx.records.try_gate(_gate_key(charge.tenant)):
                raise _Contended
            _close(
                tx,
                None,
                charge,
                tx.records.now(),
                None,
                "LEASE_EXPIRED" if charge.state == "SENT" else "QUEUE_TIMEOUT",
            )
            return True

        try:
            return self._retry_gate(apply)
        except QuotaDenied:
            raise PersistenceError("Could not recover expired model request") from None

    def reconcile(self, p: Principal, ref: str, key: str, body: Reconcile) -> CommandResult:
        def apply(tx: ControlPlaneUnitOfWork) -> CommandResult:
            org = _authorize(tx, p, admin=True)
            charge = tx.records.get(Charge, ref)
            if charge.tenant != org or charge.owner == account_key(p):
                raise AuthorizationDeniedError

            def change(_: str) -> Charge:
                if charge.version != body.expected_version or charge.state != "UNKNOWN":
                    raise EntityConflictError
                settle(tx, charge, body.actual)
                updated = charge.advance(
                    state="SETTLED",
                    reason="RECONCILED_OVERRUN" if body.actual > charge.planned else "RECONCILED",
                    actual=body.actual,
                    reconciliation=body.reference,
                    updated_at=tx.records.now(),
                )
                tx.records.save(updated)
                return updated

            return command(
                tx,
                p,
                "ai_reconcile",
                key,
                [ref, body.model_dump(mode="json")],
                p.authorized_domains,
                change,
            )

        return self._write(p, apply)
