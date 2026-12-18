"""Approval, idempotency and real PolicyCompiler/authorization fence scenarios."""

import asyncio
import secrets
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import EntityConflictError, IdempotencyConflictError
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    Principal,
    RbacPolicySpec,
    RetryClass,
)
from services.control_plane.schemas.workflow import (
    AccessAction,
    AccessDecision,
    CommandAttempt,
    CommandResult,
    RequestAccess,
)
from services.control_plane.services.access import AccessService
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.transactions import Factory
from services.data_mcp.catalog import list_assets
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_repositories_uow import audit

REQUEST = RequestAccess(
    policy_id="temporary_east", duration_seconds=3600, reason="Reconcile refunds"
)


def person(name: str, *roles: str, company: str = "acme") -> Principal:
    return Principal(
        principal_id=name,
        subject=name,
        tenant_id=company,
        authorized_domains=("sales",),
        clearance=ClearanceLevel.CONFIDENTIAL,
        roles=("department:east", *roles),
    )


READER = person("reader")
MANAGER = person("lead", "manager:east")
OWNER = person("owner", "asset-owner:orders")
COMPLIANCE = person("legal", "compliance:sales")


def setup_access(factory: Factory, *, sensitive: bool = False) -> AccessService:
    with factory() as tx:
        tx.rbac_policies.create(
            RbacPolicySpec(
                policy_id=REQUEST.policy_id,
                principal_match="requestable:east",
                domain_id="sales",
                max_clearance=ClearanceLevel.CONFIDENTIAL if sensitive else ClearanceLevel.INTERNAL,
                allowed_assets=("orders",),
                denied_columns=("email",),
                row_filter_sql="status = 'paid'",
            ),
            audit=audit("temporary"),
        )
        tx.commit()
    return AccessService(factory)


def act(
    s: AccessService,
    ref: str,
    who: Principal,
    v: int,
    action: AccessAction = "APPROVE",
    key: str | None = None,
) -> CommandResult:
    return s.decide(
        who,
        ref,
        key or uuid4().hex,
        AccessDecision(expected_version=v, action=action, reason="Checked"),
    )


def approve(s: AccessService) -> str:
    ref = s.request(READER, "employee_request", REQUEST).entity_id
    act(s, ref, MANAGER, 1)
    act(s, ref, OWNER, 2)
    assert s.get(READER, ref).state == "ACTIVE"
    return ref


def submit_many(s: AccessService) -> str:
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda _: s.request(READER, "same-key-100", REQUEST), range(100)))
    assert len({r.entity_id for r in results}) == len({r.original_trace for r in results}) == 1
    assert len({r.trace_id for r in results}) == 100 and sum(r.replayed for r in results) == 99
    with pytest.raises(IdempotencyConflictError):
        s.request(
            READER, "same-key-100", REQUEST.model_copy(update={"reason": "different purpose"})
        )
    with s.factory() as tx:
        linked = tx.records.get(CommandAttempt, results[0].trace_id)
        assert (
            len(tx.records.page(CommandAttempt, {"receipt_id": linked.receipt_id}, limit=101))
            == 100
        )
        assert all(
            tx.audit_traces.get_by_trace_id(r.trace_id).principal_id == "reader" for r in results
        )
    return results[0].entity_id


def race(s: AccessService, ref: str) -> None:
    gate = Barrier(2)

    def decide(action: AccessAction) -> bool:
        gate.wait(timeout=5)
        try:
            act(s, ref, MANAGER, 1, action)
            return True
        except EntityConflictError:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sum(pool.map(decide, ("APPROVE", "REJECT"))) == 1
    row = s.get(READER, ref)
    assert row.state in {"OWNER", "REJECTED"} and row.version == 2 and len(row.history) == 1


def test_command_replays_and_racing_decisions() -> None:
    s = setup_access(Harness().uow)
    race(s, submit_many(s))


def test_sensitive_approval_chain_has_separation_of_duties() -> None:
    h = Harness()
    s = setup_access(h.uow, sensitive=True)
    assert s.offers(READER)[0].compliance_required
    ref = s.request(READER, "my-request", REQUEST).entity_id
    assert s.inbox(MANAGER, "sales", "MANAGER")[0].record_id == ref
    for user in (
        person("reader", "manager:east"),
        OWNER,
        person("other", "manager:west"),
        person("x", "manager:east", company="other"),
    ):
        with pytest.raises(AuthorizationDeniedError):
            act(s, ref, user, 1)
    act(s, ref, MANAGER, 1, key="manager-action")
    assert act(s, ref, MANAGER, 1, key="manager-action").replayed
    with pytest.raises(AuthorizationDeniedError):
        act(s, ref, person("lead", "asset-owner:orders"), 2)
    with pytest.raises(AuthorizationDeniedError):
        s.get(person("stranger"), ref)
    act(s, ref, OWNER, 2)
    assert s.get(READER, ref).state == "COMPLIANCE"
    with pytest.raises(AuthorizationDeniedError):
        list_assets(h.uow, READER, "no_access", None, None, 12)
    act(s, ref, COMPLIANCE, 3)
    assert s.get(READER, ref).state == "ACTIVE"
    assert len(list_assets(h.uow, READER, "permitted", None, None, 12)["assets"]) == 1
    act(s, ref, READER, 4, "REVOKE")
    assert s.get(READER, ref).state == "REVOKED"
    with pytest.raises(AuthorizationDeniedError):
        list_assets(h.uow, READER, "no_access", None, None, 12)


def test_withdraw_reject_and_template_change() -> None:
    h = Harness()
    s = setup_access(h.uow)
    for who, action in ((READER, "WITHDRAW"), (MANAGER, "REJECT")):
        ref = s.request(READER, uuid4().hex, REQUEST).entity_id
        act(s, ref, who, 1, "WITHDRAW" if action == "WITHDRAW" else "REJECT")
        with pytest.raises(EntityConflictError):
            act(s, ref, MANAGER, 1)
    with pytest.raises(AuthorizationDeniedError):
        s.request(READER, "own-policy", REQUEST.model_copy(update={"policy_id": "orders"}))
    ref = s.request(READER, uuid4().hex, REQUEST).entity_id
    act(s, ref, MANAGER, 1)
    with h.uow() as tx:
        template = tx.rbac_policies.get_by_id(REQUEST.policy_id)
        tx.rbac_policies.upsert(
            template.model_copy(update={"row_filter_sql": None}), audit=audit("changed")
        )
        tx.commit()
    with pytest.raises(AuthorizationDeniedError):
        act(s, ref, OWNER, 2)
    assert s.get(READER, ref).state == "OWNER"


async def test_scoped_sql_denied_before_after_and_across_tenants() -> None:
    h = Harness()
    s = setup_access(h.uow)
    assert (await h.run(1, principal=READER)).status == "DENIED"
    ref = approve(s)
    ok = await h.run(2, principal=READER)
    assert ok.status == "OK" and "paid" in str(ok.decision.compiled_sql)
    assert (await h.run(3, principal=READER)).cache_status == "HIT"
    blocked = await h.run(4, principal=READER, query="SELECT email FROM orders")
    assert blocked.decision.retry_class == RetryClass.TERMINAL_BLOCK
    assert (await h.run(5, principal=person("reader", company="other"))).status == "DENIED"
    assert (await h.run(6, principal=person("alias", "requestable:east"))).status == "DENIED"
    act(s, ref, OWNER, 3, "REVOKE")
    assert (await h.run(7, principal=READER)).status == "DENIED"
    assert len(h.db.handles) == 1


@pytest.mark.parametrize("change", ["expire", "revoke"])
async def test_while_warehouse_is_reading(change: str) -> None:
    h = Harness()
    s = setup_access(h.uow)
    ref = approve(s)
    later = s.get(READER, ref).expires_at + timedelta(seconds=1)
    h.db.release.clear()
    h.db.barrier = asyncio.Barrier(2)
    result = h.run(10, principal=READER)
    await asyncio.wait_for(h.db.barrier.wait(), 5)
    if change == "revoke":
        act(s, ref, OWNER, 3, "REVOKE")
    with patch("services.control_plane.services.access.datetime") as clock:
        clock.now.return_value = later
        if change == "expire":
            assert s.get(READER, ref).state == "EXPIRED"
        h.db.release.set()
        final = await result
        assert final.status == "DENIED" and final.result is None and h.cache.writes == 0
        assert (await h.run(11, principal=READER)).status == "DENIED"


def test_shared_api_requires_idempotency_and_returns_a_reference() -> None:
    h = Harness()
    setup_access(h.uow)
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    session = SharedSessions(h.uow, lambda: JwtAuthService(config))
    headers = {"Authorization": "Bearer " + session.issue(READER).access_token}
    app = create_control_plane_app(config, h.uow, shared_sessions=True)
    with TestClient(app) as client:
        base = "/api/v1/access/requests"
        data = REQUEST.model_dump(mode="json")
        assert client.post(base, headers=headers, json=data).status_code == 422
        headers["Idempotency-Key"] = "ui-request"
        one = client.post(base, headers=headers, json=data)
        assert one.status_code == 200 and one.json()["replayed"] is False
        two = client.post(base, headers=headers, json=data)
        assert two.json()["replayed"] and two.json()["original_trace"] == one.json()["trace_id"]
        assert (
            client.post(base, headers=headers, json=data | {"duration_seconds": 100}).status_code
            == 409
        )
        detail = client.get(base + "/" + one.json()["entity_id"], headers=headers)
        assert detail.json()["state"] == "MANAGER" and detail.headers["cache-control"] == "no-store"


def test_transaction_rolls_back_all_state_when_audit_cannot_be_recorded() -> None:
    from services.control_plane.repositories.errors import PersistenceError
    from services.control_plane.schemas.workflow import AccessCase
    from services.control_plane.services.transactions import account_key

    s = setup_access(Harness().uow)
    with (
        patch("services.control_plane.services.commands.audit", side_effect=PersistenceError),
        pytest.raises(PersistenceError),
    ):
        s.request(READER, "business-key", REQUEST)
    with s.factory() as tx:
        assert not tx.records.page(AccessCase, {"applicant_key": account_key(READER)})
    assert not s.request(READER, "business-key", REQUEST).replayed


def test_no_overlapping_grant_and_role_must_survive_replay() -> None:
    s = setup_access(Harness().uow)
    approve(s)
    second = s.request(READER, uuid4().hex, REQUEST).entity_id
    act(s, second, MANAGER, 1, key="sign-off")
    with pytest.raises(AuthorizationDeniedError):
        act(s, second, person("lead", "asset-owner:orders"), 1, key="sign-off")
    with pytest.raises(EntityConflictError):
        act(s, second, OWNER, 2)


async def test_assistant_publication_after_time_only_expiry_is_suppressed() -> None:
    from unittest.mock import Mock

    from services.assistant.service import AssistantOrchestrationService, _QueryTools
    from services.assistant.state import AssistantQueryRequest

    h = Harness()
    service = setup_access(h.uow)
    ref = approve(service)
    expires = service.get(READER, ref).expires_at
    assistant = AssistantOrchestrationService(Mock(), Mock(), h.uow)
    port = _QueryTools(
        Mock(), Mock(), h.uow, READER, AssistantQueryRequest(question="orders"), "assistant_expiry"
    )
    port.routing_catalog()
    assert port.temporary
    port.epochs = port.catalog_epochs
    await port.check_epochs()
    with patch("services.control_plane.services.access.datetime") as clock:
        clock.now.return_value = expires
        with pytest.raises(AuthorizationDeniedError):
            await port.check_epochs()
        assert not await assistant._append(
            audit("expired_answer", principal="reader"), expected_epochs=port.epochs, access=port
        )
    with h.uow() as tx:
        row = tx.audit_traces.get_by_trace_id("trace_expired_answer")
        assert row.status_code == "DENIED" and not row.local_citation_ids
