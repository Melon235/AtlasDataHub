import secrets

import pytest
from fastapi.testclient import TestClient

from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.finance import BookView
from tests.stage10.fixtures import EMPLOYEE, PUBLISHER, REVIEWER
from tests.stage12.support import issue
from tests.stage13.support import exports
from tests.stage15.support import APPROVE, CONTROLLER, ERP, MAKER, batch, confirm, mirrored, sales
from tests.unit.test_data_mcp_tools_e2e import AUTH


def test_staff_http_end_to_end_and_body_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    key = secrets.token_bytes(32)
    monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key.hex())
    root = "/api/v1/finance/books"
    with exports(1, key=key) as case:
        file = sales(case)
        path = root + "/" + case.report
        api = create_control_plane_app(
            AUTH, case.factory, shared_sessions=True, report_service=case.core.service
        )

        def headers(p: Principal) -> dict[str, str]:
            return {"Authorization": issue(case.factory, p), "Idempotency-Key": "traceable-key"}

        maker, controller, erp = map(headers, (MAKER, CONTROLLER, ERP))
        with TestClient(api) as client:
            assert client.post(root, json={}).status_code in (401, 403)
            assert (
                client.post(root, headers=headers(EMPLOYEE), json={"export_id": file}).status_code
                == 403
            )
            assert (
                client.post(
                    root, headers=maker, json={"export_id": file, "amount_cents": 1}
                ).status_code
                == 422
            )
            response = client.post(root, headers=maker, json={"export_id": file})
            assert response.status_code == 200 and response.json()["entity_id"] == case.report
            assert (
                client.post(
                    path + "/orders", headers=maker, json={"export_id": file, "expected_version": 1}
                ).status_code
                == 200
            )
            payload = batch(mirrored(3)[0]).model_dump(mode="json")
            assert (
                client.post(path + "/settlements", headers=maker, json=payload).status_code == 403
            )
            assert (
                client.post(path + "/settlements", headers=erp, content=b" " * 65537).status_code
                == 413
            )
            assert client.post(path + "/settlements", headers=erp, json=payload).status_code == 200
            assert client.post(path + "/settlements", headers=erp, json=payload).json()["replayed"]
            assert (
                client.post(
                    path + "/settlements",
                    headers=erp,
                    json=batch(*mirrored(3)).model_dump(mode="json"),
                ).status_code
                == 409
            )
            assert client.get(path, headers=erp).status_code == 403
            (item,) = client.get(path + "/positions?state=OPEN", headers=maker).json()
            assert item["difference"] == "REFUND_AMOUNT" and item["order_id"] == 3
            assert len(client.get(path + "/postings", headers=maker).json()) == 1
            assert client.get(path + "/postings?order_id=6", headers=maker).json() == []
            assert client.get(path + "/orders/3", headers=maker).json() == item
            request = {"expected_version": item["version"], "accept": "SALES", "reason": "退款在途"}
            proposed = client.post(
                path + "/orders/3/adjustments", headers=maker, json=request
            ).json()["entity_id"]
            decision = f"{path}/adjustments/{proposed}/decisions"
            assert (
                client.post(decision, headers=controller, json=APPROVE.model_dump()).status_code
                == 200
            )
            assert (
                client.get(path + "/adjustments", headers=controller).json()[0]["state"]
                == "APPROVED"
            )
            current = client.get(path, headers=controller)
            assert current.headers["Cache-Control"] == "no-store"
            command = confirm(BookView.model_validate(current.json())).model_dump(mode="json")
            assert client.post(path + "/close", headers=controller, json=command).status_code == 200
            assert client.post(path + "/close", headers=controller, json=command).json()["replayed"]
            snapshot = client.get(path + "/closings/1", headers=maker).json()["snapshot"]
            assert (
                snapshot["expected_close_cents"] == 1000 and snapshot["book"]["state"] == "CLOSED"
            )
            req = {"expected_version": snapshot["book"]["version"], "reason": "批准后补登在途单据"}
            review = client.post(path + "/reopenings", headers=maker, json=req).json()["entity_id"]
            assert (
                client.post(
                    f"{path}/reopenings/{review}/decisions",
                    headers=controller,
                    json=APPROVE.model_dump(),
                ).status_code
                == 200
            )
            assert client.get(path + "/reopenings", headers=maker).json()[0]["state"] == "APPROVED"
            assert client.get(path, headers=maker).json()["book"]["state"] == "OPEN"


def test_review_http_uses_live_mcp_digest_and_current_staff_roles() -> None:
    with exports(2) as case:
        api = create_control_plane_app(
            AUTH, case.factory, shared_sessions=True, report_service=case.core.service
        )
        maker = {"Authorization": issue(case.factory, PUBLISHER), "Idempotency-Key": "window-entry"}
        controller = {
            "Authorization": issue(case.factory, REVIEWER),
            "Idempotency-Key": "window-review",
        }
        with TestClient(api) as client:
            req = {
                "expected_version": 1,
                "starts": "2026-10",
                "through": "2026-11",
                "reason": "四季度调整净额口径",
            }
            uid = client.post(
                f"/api/v1/reports/{case.report}/rules", headers=maker, json=req
            ).json()["entity_id"]
            path = "/api/v1/report-rules/" + uid
            proof = client.get(path + "/evidence", headers=controller).json()
            body = APPROVE.model_dump() | {"evidence_digest": proof["digest"]}
            assert (
                client.post(path + "/decisions", headers=controller, json=body).status_code == 200
            )
            assert client.get(path, headers=maker).json()["state"] == "APPROVED"
        other = create_control_plane_app(AUTH, case.factory, shared_sessions=False)
        with TestClient(other) as client:
            assert client.get(path, headers=maker).status_code == 404
