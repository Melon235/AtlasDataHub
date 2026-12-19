"""Shared-session authority, dormant work, terminal decisions and rollback."""

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.deliveries import Delivery, Failure, PostedPart, Suspension
from services.control_plane.schemas.finance import SettlementBatch
from services.control_plane.schemas.operations import AccountAuthority
from services.control_plane.services import delivery_work
from services.control_plane.services.delivery_work import DeliveryWorker
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.transactions import account_key
from tests.stage8.test_access import person
from tests.stage10.fixtures import staff
from tests.stage12.support import issue
from tests.stage13.support import exports
from tests.stage15.support import CONTROLLER, ERP, MAKER, batch, confirm, event, mirrored, open_book
from tests.stage17.support import BANK, ISSUER, SEAL, declaration, deliver, intake
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_repositories_uow import audit

FIRST = batch(*mirrored(3))


def test_delivery_http_is_private_and_accept_is_not_posted() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        root = "/api/v1/finance/books/" + ref
        path = root + "/deliveries"
        api = create_control_plane_app(
            AUTH, case.factory, shared_sessions=True, report_service=case.core.service
        )
        plan = declaration(svc.get(CONTROLLER, ref).book, [FIRST])

        def headers(p: Principal) -> dict[str, str]:
            return {"Authorization": issue(case.factory, p), "Idempotency-Key": "request-0001"}

        issuer, erp, bank, closer = map(headers, (ISSUER, ERP, BANK, CONTROLLER))
        with TestClient(api) as client:
            body = plan.model_dump(mode="json")
            assert client.post(path, json=body).status_code in (401, 403)
            assert client.post(path, headers=erp, json=body).status_code == 403
            response = client.post(path, headers=issuer, json=body)
            assert response.status_code == 200
            delivery = path + "/" + response.json()["entity_id"]
            assert client.get(delivery, headers=bank).status_code == 403
            assert client.get(delivery, headers=erp).json()["missing"] == [1]
            assert client.get(delivery + "?limit=201", headers=issuer).status_code == 422
            payload = FIRST.model_dump(mode="json")
            assert client.post(root + "/settlements", headers=erp, json=payload).status_code == 409
            part = delivery + "/parts/1"
            assert client.put(part, content=b" " * 65537, headers=erp).status_code == 413
            assert client.put(part, headers=bank, json=payload).status_code == 403
            assert client.put(part, headers=erp, json=payload).status_code == 202
            assert client.put(part, headers=erp, json=payload).json()["replayed"]
            progress = client.get(delivery, headers=erp)
            assert (
                progress.headers["cache-control"] == "no-store" and "event_id" not in progress.text
            )
            assert progress.json()["received"][0]["ordinal"] == 1
            assert (
                client.post(delivery + "/seal", headers=erp, json=SEAL.model_dump()).status_code
                == 403
            )
            assert (
                client.post(delivery + "/seal", headers=issuer, json=SEAL.model_dump()).status_code
                == 200
            )
            assert client.get(root, headers=closer).json()["book"]["events"] == 0
            assert client.get(part + "/receipt", headers=erp).status_code == 409
            assert DeliveryWorker(case.factory).tick()
            receipt = client.get(part + "/receipt", headers=erp)
            assert receipt.status_code == 200 and receipt.json()["prefix"] == plan.digest
            assert client.get(part + "/receipt", headers=bank).status_code == 403
            assert client.get(delivery, headers=issuer).json()["delivery"]["state"] == "POSTED"
            ready = confirm(svc.get(CONTROLLER, ref))
            assert (
                client.post(
                    root + "/close", headers=closer, json=ready.model_dump(mode="json")
                ).status_code
                == 200
            )
        local = create_control_plane_app(AUTH, case.factory, shared_sessions=False)
        with TestClient(local) as client:
            assert client.get(delivery, headers=issuer).status_code == 404


@pytest.mark.parametrize("actor", [ERP, ISSUER])
def test_authority_rechecked_on_dispatch_and_replay(actor: Principal) -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        uid = deliver(api, svc.get(CONTROLLER, ref).book, FIRST)
        with case.factory() as tx:
            grant = tx.records.get(AccountAuthority, account_key(actor))
            tx.records.save(grant.advance(enabled=False))
            tx.commit()
        with pytest.raises(AuthorizationDeniedError):
            if actor == ERP:
                api.accept(ERP, ref, uid, 1, f"upload-{ref}-1", FIRST)
            else:
                api.seal(ISSUER, ref, uid, "seal-" + ref, SEAL)
        worker = DeliveryWorker(case.factory)
        assert worker.tick() and not worker.tick()
        assert api.status(MAKER, ref, uid).delivery.failure == "AUTHORITY"
        assert not svc.postings(MAKER, ref)
        with pytest.raises(EntityConflictError):
            svc.close(
                CONTROLLER,
                ref,
                "refused-close",
                confirm(svc.get(MAKER, ref), expected_events=2),
            )


def test_scoped_sources_dual_roles_and_manual_suspension() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        book = svc.get(CONTROLLER, ref).book
        plan = declaration(book, [FIRST])
        dual = staff(
            "both",
            "report-exporter",
            "settlement-manifest:erp",
            "settlement:erp",
            "finance-controller",
        )
        issue(case.factory, dual)
        uid = api.declare(dual, ref, "dual-plan", plan).entity_id
        for other in (
            dual,
            person("other", "east-reader", "report-exporter", "settlement:erp", company="outside"),
            person("wrong-region", "west-reader", "report-exporter", "settlement:erp"),
        ):
            issue(case.factory, other)
            with pytest.raises(AuthorizationDeniedError):
                api.accept(other, ref, uid, 1, "no-grant", FIRST)
        issue(case.factory, BANK)
        with pytest.raises(AuthorizationDeniedError):
            api.accept(
                BANK,
                ref,
                uid,
                1,
                "wrong-source",
                SettlementBatch(source="BANK", entries=FIRST.entries),
            )
        for n, month in enumerate((8, 10)):
            with pytest.raises(ScopeValidationError):
                api.accept(
                    ERP,
                    ref,
                    uid,
                    1,
                    f"out-of-period-{n}",
                    batch(event(3, 1, "invalid", month=month)),
                )
        api.accept(ERP, ref, uid, 1, "delivered", FIRST)
        api.seal(dual, ref, uid, "dual-seal", SEAL)
        request = Suspension(expected_version=2, reason="外部回单需重新核实")
        with pytest.raises(AuthorizationDeniedError):
            api.suspend(ERP, ref, uid, "no-authority", request)
        api.suspend(MAKER, ref, uid, "please-stop", request)
        blocked = api.status(MAKER, ref, uid).delivery
        assert blocked.state == "BLOCKED" and blocked.failure == "SUSPENDED"
        assert blocked.suspended_by == account_key(MAKER) and blocked.explanation == request.reason
        assert not DeliveryWorker(case.factory).tick()
        valid = declaration(svc.get(MAKER, ref).book, [FIRST], previous=blocked)
        next_id = api.declare(ISSUER, ref, "new-header", valid).entity_id
        api.accept(ERP, ref, next_id, 1, "delivered-again", FIRST)
        api.seal(ISSUER, ref, next_id, "replacement-seal", SEAL)
        assert DeliveryWorker(case.factory).tick()
        with pytest.raises(AuthorizationDeniedError):
            svc.close(dual, ref, "not-independent", confirm(svc.get(MAKER, ref)))


def test_terminal_decision_parked_once_and_audited() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        uid = deliver(api, svc.get(CONTROLLER, ref).book, FIRST)
        worker = DeliveryWorker(case.factory)
        record = audit("declined_settlement")
        park = delivery_work._block
        attempts = 0

        def contested(tx: Tx, row: Delivery, reason: Failure) -> None:
            nonlocal attempts
            attempts += 1
            park(tx, row, reason)
            if attempts == 1:
                raise ConcurrentWriteConflictError

        with (
            patch.object(delivery_work, "access", side_effect=ReportBlocked(record)) as gate,
            patch.object(delivery_work, "_block", contested),
        ):
            assert worker.tick() and not worker.tick()
            assert gate.call_count == 1 and attempts == 2
        with case.factory() as tx:
            assert tx.audit_traces.get_by_trace_id(record.trace_id) == record
        assert api.status(MAKER, ref, uid).delivery.failure == "POLICY"
        assert svc.get(MAKER, ref).book.events == 0


def test_loss_after_inserts_before_cursor_commit_rolls_back_everything() -> None:
    with exports(1) as case:
        svc, ref = open_book(case), case.report
        api = intake(case.factory)
        uid = deliver(api, svc.get(CONTROLLER, ref).book, FIRST)
        worker = DeliveryWorker(case.factory)
        with patch(
            "services.control_plane.services.delivery_work.audit", side_effect=PersistenceError
        ):
            with pytest.raises(PersistenceError):
                worker.tick()
        assert api.status(MAKER, ref, uid).delivery.processed == 0
        assert not svc.postings(MAKER, ref)
        with case.factory() as tx:
            assert not tx.records.page(PostedPart, {"book_id": ref})
        assert worker.tick() and not worker.tick()
        assert len(svc.postings(MAKER, ref)) == 2
