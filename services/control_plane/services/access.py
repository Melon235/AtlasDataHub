"""Department review, domain approval and time-bound, policy-derived access."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from services.control_plane.repositories.errors import EntityConflictError, PersistenceError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetType,
    ClearanceLevel,
    Principal,
    RbacPolicySpec,
)
from services.control_plane.schemas.workflow import (
    AccessCase,
    AccessDecision,
    AccessStep,
    CommandResult,
    Offer,
    RequestAccess,
)
from services.control_plane.services.commands import command, department, tenant
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.jobs import access_event
from services.control_plane.services.transactions import Factory, account_key, atomic, identity

_PENDING = {"MANAGER", "OWNER", "COMPLIANCE"}
_LIVE = _PENDING | {"ACTIVE"}


def _offer(tx: ControlPlaneUnitOfWork, policy: RbacPolicySpec, group: str) -> tuple[Offer, str]:
    if (
        not policy.is_active
        or policy.principal_match != f"requestable:{group}"
        or len(policy.allowed_assets) != 1
    ):
        raise AuthorizationDeniedError
    domain = tx.domains.get_by_id(policy.domain_id)
    asset = tx.data_assets.get_by_id(policy.allowed_assets[0])
    if not (
        domain.is_active
        and asset.is_active
        and asset.domain_id == domain.domain_id
        and asset.asset_type == AssetType.DERIVED_TABLE
        and policy.max_clearance.allows(asset.classification)
    ):
        raise AuthorizationDeniedError
    offer = Offer(
        policy_id=policy.policy_id,
        asset_id=asset.asset_id,
        domain_id=domain.domain_id,
        compliance_required=policy.max_clearance.allows(ClearanceLevel.CONFIDENTIAL),
    )
    return offer, identity(
        policy.model_dump(mode="json"), asset.model_dump(mode="json"), domain.owner
    )


def _check(tx: ControlPlaneUnitOfWork, row: AccessCase) -> RbacPolicySpec:
    policy = tx.rbac_policies.get_by_id(row.policy_id)
    offer, stamp = _offer(tx, policy, row.department)
    if (
        offer.domain_id != row.domain_id
        or offer.asset_id != row.asset_id
        or offer.compliance_required != row.compliance_required
        or stamp != row.policy_snapshot
    ):
        raise AuthorizationDeniedError
    return policy


def temporary_policies(
    tx: ControlPlaneUnitOfWork, p: Principal, domains: Sequence[str]
) -> tuple[RbacPolicySpec, ...]:
    if not p.tenant_id or not any(r.startswith("department:") for r in p.roles):
        return ()
    group = department(p)
    rows = tx.records.page(
        AccessCase,
        {"applicant_key": account_key(p), "state": "ACTIVE"},
        unexpired_at=datetime.now(UTC),
        limit=101,
    )
    if len(rows) > 100:
        raise PersistenceError("Excess active grants")
    result = []
    for row in rows:
        if row.tenant != tenant(p) or row.department != group or row.domain_id not in domains:
            continue
        policy = _check(tx, row)
        if not p.clearance.allows(policy.max_clearance):
            continue
        result.append(
            policy.model_copy(
                update={
                    "principal_match": p.principal_id,
                    "policy_id": "temporary_" + row.record_id,
                }
            )
        )
    return tuple(result)


def permanent_policies(
    tx: ControlPlaneUnitOfWork, p: Principal, domains: Sequence[str]
) -> list[RbacPolicySpec]:
    subjects = (p.principal_id, *p.roles, *(f"role:{r}" for r in p.roles))
    ordinary = tx.rbac_policies.list_for_principals(
        [s for s in subjects if not s.startswith("requestable:")], domains
    )
    return ordinary


def effective_policies(
    tx: ControlPlaneUnitOfWork, p: Principal, domains: Sequence[str]
) -> list[RbacPolicySpec]:
    return [*permanent_policies(tx, p, domains), *temporary_policies(tx, p, domains)]


def _visible(row: AccessCase, now: datetime) -> AccessCase:
    if row.state in _LIVE and now >= row.expires_at:
        return row.model_copy(update={"state": "EXPIRED"})
    return row


def _roles(tx: ControlPlaneUnitOfWork, p: Principal, row: AccessCase) -> set[str]:
    if tenant(p) != row.tenant or row.domain_id not in p.authorized_domains:
        return set()
    domain = tx.domains.get_by_id(row.domain_id)
    tx.domains.get_domain_epochs((row.domain_id,))
    if not domain.is_active:
        return set()
    roles = set()
    if account_key(p) == row.applicant_key:
        roles.add("APPLICANT")
    if "manager:" + row.department in p.roles:
        roles.add("MANAGER")
    if domain.owner == p.principal_id or "asset-owner:" + row.asset_id in p.roles:
        roles.add("OWNER")
    if row.compliance_required and "compliance:" + row.domain_id in p.roles:
        roles.add("COMPLIANCE")
    if "platform-admin" in p.roles:
        roles.add("ADMIN")
    return roles


class AccessService:
    def __init__(self, factory: Factory) -> None:
        self.factory = factory

    def offers(self, p: Principal) -> tuple[Offer, ...]:
        group = department(p)
        with self.factory() as tx:
            tx.set_read_only()
            tx.domains.get_domain_epochs(p.authorized_domains)
            policies = tx.rbac_policies.list_for_principals(
                ("requestable:" + group,), p.authorized_domains
            )
            return tuple(
                _offer(tx, policy, group)[0]
                for policy in policies
                if p.clearance.allows(policy.max_clearance)
            )

    def request(self, p: Principal, key: str, body: RequestAccess) -> CommandResult:
        group = department(p)

        def write(tx: ControlPlaneUnitOfWork) -> CommandResult:
            policy = tx.rbac_policies.get_by_id(body.policy_id)
            if policy.domain_id not in p.authorized_domains or not p.clearance.allows(
                policy.max_clearance
            ):
                raise AuthorizationDeniedError
            tx.domains.get_domain_epochs((policy.domain_id,))
            offer, stamp = _offer(tx, policy, group)

            def create(ref: str) -> AccessCase:
                now = datetime.now(UTC)
                row = AccessCase(
                    record_id=ref,
                    tenant=tenant(p),
                    applicant_key=account_key(p),
                    applicant=p.principal_id,
                    department=group,
                    **offer.model_dump(),
                    policy_snapshot=stamp,
                    reason=body.reason,
                    submitted_at=now,
                    expires_at=now + timedelta(seconds=body.duration_seconds),
                )
                tx.records.add(row)
                access_event(tx, row)
                return row

            return command(
                tx,
                p,
                "access_request",
                key,
                (group, body.model_dump(mode="json")),
                (offer.domain_id,),
                create,
            )

        return atomic(self.factory, write)

    def decide(self, p: Principal, ref: str, key: str, body: AccessDecision) -> CommandResult:
        def write(tx: ControlPlaneUnitOfWork) -> CommandResult:
            row = tx.records.get(AccessCase, ref)
            roles = _roles(tx, p, row)
            review = body.action in ("APPROVE", "REJECT")
            if (
                (review and (not roles.intersection(_PENDING) or "APPLICANT" in roles))
                or (body.action == "WITHDRAW" and "APPLICANT" not in roles)
                or (
                    body.action == "REVOKE"
                    and not roles.intersection({"APPLICANT", "ADMIN", "OWNER", "COMPLIANCE"})
                )
            ):
                raise AuthorizationDeniedError

            if review and body.expected_version <= len(row.history):
                original = row.history[body.expected_version - 1]
                if original.actor == p.principal_id and original.step not in roles:
                    raise AuthorizationDeniedError

            def apply(_: str) -> AccessCase:
                now = datetime.now(UTC)
                if now >= row.expires_at or body.expected_version != row.version:
                    raise EntityConflictError
                if body.action == "REVOKE":
                    if row.state != "ACTIVE":
                        raise EntityConflictError
                    target = "REVOKED"
                else:
                    if row.state not in _PENDING:
                        raise EntityConflictError
                    if review and (
                        row.state not in roles
                        or any(h.actor == p.principal_id for h in row.history)
                    ):
                        raise AuthorizationDeniedError
                    if body.action == "APPROVE":
                        _check(tx, row)
                        target = {
                            "MANAGER": "OWNER",
                            "OWNER": "COMPLIANCE" if row.compliance_required else "ACTIVE",
                            "COMPLIANCE": "ACTIVE",
                        }[row.state]
                    else:
                        target = "REJECTED" if review else "WITHDRAWN"
                step = AccessStep(
                    step=row.state,
                    actor=p.principal_id,
                    action=body.action,
                    reason=body.reason,
                    at=now,
                )
                updated = row.advance(state=target, history=(*row.history, step))
                if target == "ACTIVE":
                    active = tx.records.page(
                        AccessCase,
                        {"applicant_key": row.applicant_key, "state": "ACTIVE"},
                        unexpired_at=now,
                        limit=100,
                    )
                    if len(active) >= 100 or any(r.asset_id == row.asset_id for r in active):
                        raise EntityConflictError
                tx.records.save(updated)
                access_event(tx, updated)
                if target in ("ACTIVE", "REVOKED"):
                    tx.domains.bump_domain_epoch(row.domain_id)
                return updated

            return command(
                tx,
                p,
                "access_decide",
                key,
                (ref, body.model_dump(mode="json")),
                (row.domain_id,),
                apply,
            )

        return atomic(self.factory, write)

    def get(self, p: Principal, ref: str) -> AccessCase:
        with self.factory() as tx:
            tx.set_read_only()
            row = tx.records.get(AccessCase, ref)
            if not _roles(tx, p, row):
                raise AuthorizationDeniedError
            return _visible(row, datetime.now(UTC))

    def inbox(
        self, p: Principal, domain: str, state: str, after: str = ""
    ) -> tuple[AccessCase, ...]:
        if domain not in p.authorized_domains or state not in _PENDING:
            raise AuthorizationDeniedError
        with self.factory() as tx:
            tx.set_read_only()
            filters = {"tenant": tenant(p), "domain_id": domain, "state": state}
            if state == "MANAGER":
                filters["department"] = department(p)
            rows = tx.records.page(
                AccessCase, filters, after=after, limit=100, unexpired_at=datetime.now(UTC)
            )
            return tuple(
                row
                for row in rows
                if p.principal_id != row.applicant
                and state in _roles(tx, p, row)
                and p.principal_id not in {s.actor for s in row.history}
            )
