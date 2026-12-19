"""Idempotent commands. The caller reauthorizes every request before looking up a receipt."""

import re
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import uuid4

from services.control_plane.repositories.errors import IdempotencyConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal, PrincipalType
from services.control_plane.schemas.operations import VersionedRecord
from services.control_plane.schemas.workflow import CommandAttempt, CommandReceipt, CommandResult
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.transactions import account_key, audit, identity


def tenant(p: Principal) -> str:
    if p.tenant_id is None or p.principal_type != PrincipalType.HUMAN_USER:
        raise AuthorizationDeniedError
    return identity(p.tenant_id)


def department(p: Principal) -> str:
    tenant(p)
    groups = [r.removeprefix("department:") for r in p.roles if r.startswith("department:")]
    if len(groups) != 1 or not re.fullmatch("[a-z][a-z0-9_-]{0,47}", groups[0]):
        raise AuthorizationDeniedError
    return groups[0]


def command(
    tx: ControlPlaneUnitOfWork,
    p: Principal,
    action: str,
    key: str,
    body: object,
    domains: tuple[str, ...],
    mutate: Callable[[str], VersionedRecord],
    *,
    immutable_id: str | None = None,
) -> CommandResult:
    tenant(p)
    if not re.fullmatch("[a-zA-Z0-9_-]{8,96}", key):
        raise ScopeValidationError
    actor = account_key(p)
    record_id = identity(actor, action, key)
    fingerprint = identity(body)
    trace = uuid4().hex

    def create(ref: str, version: int) -> CommandReceipt:
        return CommandReceipt(
            record_id=record_id,
            actor_key=actor,
            action=action,
            fingerprint=fingerprint,
            entity_id=ref,
            entity_version=version,
            original_trace=trace,
            created_at=datetime.now(UTC),
        )

    # With an immutable deterministic target, claim the command before looking
    # it up. Reading absent IDs first creates overlapping SERIALIZABLE predicate
    # locks on the receipt index. Nothing is visible until the UoW commits.
    candidate = create(immutable_id, 1) if immutable_id is not None else None
    if candidate:
        previous = (
            None if tx.records.insert_new(candidate) else tx.records.get(CommandReceipt, record_id)
        )
    else:
        previous = tx.records.find(CommandReceipt, record_id)
    if previous:
        if (
            previous.actor_key != actor
            or previous.action != action
            or previous.fingerprint != fingerprint
            or (
                candidate
                and (previous.entity_id != candidate.entity_id or previous.entity_version != 1)
            )
        ):
            raise IdempotencyConflictError
        receipt = previous
        replayed = True
    else:
        entity = mutate(identity("entity", record_id))
        if candidate:
            if (entity.record_id, entity.version) != (candidate.entity_id, 1):
                raise IdempotencyConflictError
            receipt = candidate
        else:
            receipt = create(entity.record_id, entity.version)
            tx.records.add(receipt)
        replayed = False
    audit(tx, p, action, domains, "REPLAY" if replayed else "OK", trace=trace)
    tx.records.add(CommandAttempt(record_id=trace, receipt_id=receipt.record_id))
    return CommandResult(
        entity_id=receipt.entity_id,
        entity_version=receipt.entity_version,
        trace_id=trace,
        original_trace=receipt.original_trace,
        replayed=replayed,
    )


def has_receipt(tx: ControlPlaneUnitOfWork, p: Principal, action: str, key: str) -> bool:
    return tx.records.find(CommandReceipt, identity(account_key(p), action, key)) is not None
