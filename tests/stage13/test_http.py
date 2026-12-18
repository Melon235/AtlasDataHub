import hashlib
import secrets

import pytest
from fastapi.testclient import TestClient

from services.control_plane.main import create_control_plane_app
from services.control_plane.services.export_csv import HEADER
from services.control_plane.services.export_download import RangeError, byte_range
from tests.stage10.fixtures import EMPLOYEE, staff
from tests.stage12.support import issue
from tests.stage13.support import FINANCE, REQUEST, exports
from tests.unit.test_data_mcp_tools_e2e import AUTH


@pytest.mark.parametrize(
    "raw",
    [
        "bytes=0-1,3-4",
        "bytes=4-2",
        "bytes=-0",
        "bytes=-",
        "bytes=5-",
        "items=0-",
        "bytes=" + ("9" * 32) + "-",
    ],
)
def test_invalid_single_range(raw: str) -> None:
    with pytest.raises(RangeError):
        byte_range(5, raw)


def test_range_limit_and_suffix() -> None:
    assert byte_range(5, "bytes=-2") == (3, 4)
    assert byte_range(5, "bytes=-20") == (0, 4)
    assert byte_range(5, "bytes=1-18") == (1, 4)


def test_accepted_only_by_authorized_exporter_and_resumable_across_api_replicas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = secrets.token_bytes(32)
    monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key.hex())
    with exports(1007, key=key) as case:

        def api() -> TestClient:
            return TestClient(
                create_control_plane_app(
                    AUTH, case.factory, shared_sessions=True, report_service=case.core.service
                )
            )

        with api() as a, api() as b:
            uri = f"/api/v1/reports/{case.report}/versions/1/exports"
            auth = {"Authorization": case.auth, "Idempotency-Key": "monthly-export"}
            user = {
                "Authorization": issue(case.factory, EMPLOYEE),
                "Idempotency-Key": "same-report",
            }
            other = {
                "Authorization": issue(case.factory, staff("auditor", "report-exporter")),
                "Idempotency-Key": "different-export",
            }
            outside = {
                "Authorization": issue(
                    case.factory, FINANCE.model_copy(update={"tenant_id": "other"})
                ),
                "Idempotency-Key": "monthly-export",
            }
            admin = {
                "Authorization": issue(
                    case.factory, staff("manager", "report-exporter", "platform-admin")
                ),
                "Idempotency-Key": "manager-check",
            }
            body = REQUEST.model_dump()
            assert a.post(uri, json=body).status_code == 401
            assert a.post(uri, json=body, headers=user).status_code == 403
            assert a.post(uri, json=body, headers=outside).status_code == 403
            assert a.post(uri, json=body | {"columns": ["amount"]}, headers=auth).status_code == 422
            first = a.post(uri, json=body, headers=auth)
            assert first.status_code == 202, first.text
            ref = first.json()["entity_id"]
            assert b.post(uri, json=body, headers=auth).json()["replayed"]
            assert a.post(uri, json={"purpose": "MONTH_CLOSE"}, headers=auth).status_code == 409
            meta = "/api/v1/exports/" + ref
            file = meta + "/file"
            assert b.get(meta, headers=auth).json()["state"] == "QUEUED"
            assert a.get(file, headers=auth).status_code == 409
            assert case.tick()
            assert b.get(meta, headers=auth).json()["rows_written"] == 1000
            assert b.get(file, headers=auth).status_code == 409
            case.drain()
            view = b.get(meta, headers=auth).json()
            assert view["state"] == "READY" and view["total_rows"] == 1007
            for rejected in (other, outside, admin):
                assert a.get(meta, headers=rejected).status_code == 403
                assert b.get(file, headers=rejected).status_code == 403
                assert a.post(meta + "/cancel", headers=rejected).status_code == 403
            expected = HEADER + b"".join(
                f"{n * 3},1200,200,1000,1200\r\n".encode() for n in range(1, 1008)
            )
            sha = hashlib.sha256(expected).hexdigest()
            assert sha == view["sha256"] and view["size_bytes"] == len(expected)
            full = a.get(file, headers=auth)
            assert full.status_code == 200 and full.content == expected
            assert full.headers["x-file-sha256"] == sha
            assert full.headers["cache-control"] == "no-store"
            assert (
                full.headers["x-content-type-options"] == "nosniff"
                and "attachment" in full.headers["content-disposition"]
            )
            etag = full.headers["etag"]
            assert etag == '"' + sha + '"'
            assert b.head(file, headers=auth).headers["content-length"] == str(len(expected))
            at = len(expected) - 222
            left = a.get(file, headers=auth | {"Range": f"bytes=0-{at - 1}"})
            right = b.get(file, headers=auth | {"Range": f"bytes={at}-", "If-Range": etag})
            assert left.status_code == right.status_code == 206
            assert left.content + right.content == expected
            assert (
                right.headers["content-range"] == f"bytes {at}-{len(expected) - 1}/{len(expected)}"
            )
            assert b.get(file, headers=auth | {"Range": "bytes=-2"}).content == b"\r\n"
            stale = a.get(file, headers=auth | {"Range": "bytes=2-", "If-Range": '"old"'})
            assert stale.status_code == 200 and stale.content == expected
            invalid = b.get(file, headers=auth | {"Range": f"bytes={len(expected)}-"})
            assert (
                invalid.status_code == 416
                and invalid.headers["content-range"] == f"bytes */{len(expected)}"
            )
            assert b.post(meta + "/cancel", headers=auth).status_code == 200
            assert a.get(file, headers=auth).status_code == 410
            assert case.service.get(FINANCE, ref).state == "CANCELLED"


def test_unconfigured_key_and_capacity_do_not_consume_request_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = secrets.token_bytes(32)
    monkeypatch.delenv("ATLAS_EXPORT_KEY_HEX", raising=False)
    with (
        exports(1, key=key) as case,
        TestClient(
            create_control_plane_app(
                AUTH, case.factory, shared_sessions=True, report_service=case.core.service
            )
        ) as api,
    ):
        uri = f"/api/v1/reports/{case.report}/versions/1/exports"

        def reserve(purpose: str, status: int) -> str:
            response = api.post(
                uri,
                headers={"Authorization": case.auth, "Idempotency-Key": purpose},
                json={"purpose": purpose},
            )
            assert response.status_code == status
            assert key.hex() not in response.text
            if status != 202:
                return str(response.json()["reason_code"])
            payload = response.json()
            assert not payload["replayed"]
            return str(payload["entity_id"])

        assert reserve("RECONCILIATION", 503) == "PERSISTENCE_UNCONFIGURED"
        monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key.hex())
        ref = reserve("RECONCILIATION", 202)
        assert reserve("MONTH_CLOSE", 202) != ref
        assert reserve("INTERNAL_AUDIT", 429) == "EXPORT_CAPACITY_EXCEEDED"
        case.service.cancel(FINANCE, ref, "release-reservation")
        assert reserve("INTERNAL_AUDIT", 429) == "EXPORT_CAPACITY_EXCEEDED"
        case.drain()
        assert reserve("INTERNAL_AUDIT", 202) != ref
        signed = {"Authorization": case.auth}
        inbox = api.get("/api/v1/notices?domain=sales", headers=signed)
        assert inbox.status_code == 200
        (notice,) = inbox.json()
        assert notice["kind"] == "REPORT_EXPORT"
        path = f"/api/v1/exports/{notice['subject']}/file"
        monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", secrets.token_hex(32))
        denied = api.get(path, headers=signed)
        assert denied.status_code == 503 and HEADER not in denied.content
        assert "etag" not in denied.headers and "content-disposition" not in denied.headers
        monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key.hex())
        assert api.get(path, headers=signed).content == HEADER + b"3,1200,200,1000,1200\r\n"
