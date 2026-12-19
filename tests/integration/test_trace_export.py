"""Use a loopback-only receiver for the real OpenTelemetry HTTP exporter."""

import secrets

import httpx
import pytest
from fastapi import FastAPI, Request, Response

from services.control_plane.main import create_control_plane_app
from tests.stage5a.test_dual_repo_real_http_e2e import serve
from tests.stage10.fixtures import EMPLOYEE, scenario
from tests.stage12.support import issue
from tests.unit.test_data_mcp_tools_e2e import AUTH

pytestmark = pytest.mark.integration


def test_trace_collector_receives_only_route_templates(monkeypatch: pytest.MonkeyPatch) -> None:
    payloads: list[bytes] = []
    collector = FastAPI()

    @collector.post("/v1/traces")
    async def record(request: Request) -> Response:
        assert request.headers["content-type"] == "application/x-protobuf"
        payloads.append(await request.body())
        return Response(content=b"", media_type="application/x-protobuf")

    with serve(collector) as url, scenario() as case:
        ref = case.publish()
        marker = secrets.token_hex(20)
        bearer = issue(case.service.factory, EMPLOYEE)
        monkeypatch.setenv("ATLAS_OTLP_TRACES_URL", url + "/v1/traces")
        monkeypatch.setenv("ATLAS_TRACE_SAMPLE_RATIO", "1")
        app = create_control_plane_app(
            AUTH, case.service.factory, shared_sessions=True, report_service=case.service
        )
        with serve(app) as base:
            response = httpx.get(
                base + "/api/v1/reports/" + ref + "?note=" + marker,
                headers={"Authorization": bearer},
                trust_env=False,
            )
            assert response.status_code == 200
            uid = response.headers["X-Request-Id"]
        raw = b"".join(payloads)
        assert b"GET /api/v1/reports/{ref}" in raw and b"admission.wait" in raw
        assert bytes.fromhex(uid) in raw
        for value in (ref, bearer, marker, "note="):
            assert value.encode() not in raw
