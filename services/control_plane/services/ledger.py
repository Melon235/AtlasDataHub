"""Atomic token accounting. Admission and settlement always update both owners together."""

from datetime import UTC, datetime
from typing import Literal

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import ClearanceLevel, Principal, PrincipalType
from services.control_plane.schemas.quota import Charge, DispatchQueue, Limits, Slot, UsageAccount
from services.control_plane.services.commands import department, tenant
from services.control_plane.services.dispatch import pick, remove
from services.control_plane.services.transactions import account_key, audit, identity

Accounts = tuple[UsageAccount, UsageAccount]


def accounts(tx: ControlPlaneUnitOfWork, p: Principal, now: datetime) -> Accounts:
    period = now.astimezone(UTC).date().isoformat()

    def read(level: Literal["USER", "DEPARTMENT"], owner: str) -> UsageAccount:
        key = identity(tenant(p), level, owner, period)
        row = tx.records.find(UsageAccount, key)
        if row is None:
            return UsageAccount(record_id=key, period=period, level=level)
        if row.period != period or row.level != level:
            raise PersistenceError("Invalid quota owner")
        return row

    return read("USER", account_key(p)), read("DEPARTMENT", department(p))


def refusal(rows: Accounts, limits: Limits, planned: int, now: datetime) -> str:
    minute = int(now.timestamp()) // 60
    for row, cap, rate in zip(
        rows,
        (limits.user_tokens, limits.department_tokens),
        (limits.user_rpm, limits.department_rpm),
        strict=True,
    ):
        if row.minute > minute:
            raise PersistenceError("Quota clock moved backwards")
        if row.spent + row.held + planned > cap:
            return row.level + "_BUDGET"
        if row.minute == minute and row.calls >= rate:
            return row.level + "_RATE"
    return ""


def hold(tx: ControlPlaneUnitOfWork, rows: Accounts, charge: Charge) -> None:
    minute = int(charge.created_at.timestamp()) // 60
    for row in rows:
        item = row.advance(
            held=row.held + charge.planned,
            minute=minute,
            calls=1 + (row.calls if row.minute == minute else 0),
        )
        # A stored account has admitted at least one call. Its counters never reset to zero.
        if row.calls == 0:
            tx.records.add(item.model_copy(update={"version": 1}))
        else:
            tx.records.save(item)


def settle(tx: ControlPlaneUnitOfWork, charge: Charge, actual: int) -> None:
    period = charge.created_at.astimezone(UTC).date().isoformat()
    for key, level, owner in (
        (charge.user_account, "USER", charge.owner),
        (charge.department_account, "DEPARTMENT", charge.department),
    ):
        if key != identity(charge.tenant, level, owner, period):
            raise PersistenceError("Quota owner mismatch")
        row = tx.records.get(UsageAccount, key)
        if row.level != level or row.period != period or row.held < charge.planned:
            raise PersistenceError("Quota hold inconsistent")
        tx.records.save(row.advance(held=row.held - charge.planned, spent=row.spent + actual))


def schedule(tx: ControlPlaneUnitOfWork, q: DispatchQueue, limits: Limits, now: datetime) -> None:
    while (slot := pick(q, limits)) is not None:
        charge = tx.records.get(Charge, slot.ref)
        if charge.state != "WAITING" or charge.tenant != q.record_id or slot != slot_for(charge):
            raise PersistenceError("Invalid charge queue")
        q = remove(q, slot.ref)
        q = q.model_copy(update={"running": (*q.running, slot), "last_department": slot.department})
        tx.records.save(charge.advance(state="RESERVED", updated_at=now))
    tx.records.save(q.advance())


def slot_for(charge: Charge) -> Slot:
    return Slot(ref=charge.record_id, owner=charge.owner, department=charge.department)


def record(tx: ControlPlaneUnitOfWork, p: Principal | None, charge: Charge) -> None:
    actor = p or Principal(
        principal_id="quota-worker",
        subject="quota-worker",
        principal_type=PrincipalType.INTERNAL_SERVICE,
        authorized_domains=(),
        clearance=ClearanceLevel.PUBLIC_INTERNAL,
    )
    audit(
        tx,
        actor,
        "ai_" + charge.phase.lower() + "_" + charge.state.lower(),
        actor.authorized_domains,
        charge.reason or charge.state,
        trace=identity(charge.record_id, charge.version, charge.state),
    )


def elapsed(start: datetime, now: datetime) -> int:
    return max(0, int((now - start).total_seconds() * 1000))
