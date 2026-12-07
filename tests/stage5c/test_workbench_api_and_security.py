import json
import re
import secrets
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.main import create_control_plane_app
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import McpSecurityViolationError
from services.workbench.runtime import WorkbenchRuntime
from tests.unit.test_conflict_and_fanout import sql_frame
from tests.unit.test_dual_mcp_clients import ALICE, DATA, MINTER, TRACE, frame

REPO = Path(__file__).resolve().parents[2]


def test_production_has_no_workbench() -> None:
    with TestClient(create_control_plane_app()) as c:
        for path in ("/", "/login", "/workspace", "/console", "/api/v1/admin/accounts"):
            assert c.get(path).status_code == 404
        assert c.post("/api/auth/login", json={}).status_code == 404
        assert c.post("/api/workbench/session", json={"profile_id": "admin"}).status_code == 404
        assert c.get("/workbench/assets/app.js").status_code == 404


def test_brand_and_dom_safety() -> None:
    paths = [
        *(REPO / "services/workbench").rglob("*"),
        REPO / "scripts/run_workbench.py",
        REPO / "Makefile",
        REPO / "docs/stages/stage-05c-v2-report.md",
        REPO / "docs/stages/stage-05c-report.md",
    ]
    for p in paths:
        if p.is_file() and "__pycache__" not in p.parts:
            assert not re.search("demo|演示", p.read_text(), re.I), p
    static = REPO / "services/workbench/static"
    assert "innerHTML" not in (static / "app.js").read_text()
    assert not re.search(
        r"\son\w+=|<script(?![^>]*\bsrc=)", (static / "index.html").read_text(), re.I
    )


def test_headers_session_and_release(tmp_path: Path) -> None:
    rt = WorkbenchRuntime(tmp_path, hash_salt=secrets.token_hex(32))
    app = create_control_plane_app(
        JwtAuthConfig(signing_secret=secrets.token_hex(32)),
        rt.uow,
        workbench_enabled=True,
        workbench_stager=rt,
        shadow_swapper=rt.warehouse,
    )
    with TestClient(app, base_url="http://127.0.0.1:8100", client=("127.0.0.1", 1111)) as c:
        for name in (
            "/",
            "/login",
            "/workspace",
            "/console",
            "/workbench/assets/app.css",
            "/workbench/assets/app.js",
        ):
            r = c.get(name)
            assert r.status_code == 200
            assert (
                r.headers["X-Frame-Options"] == "DENY"
                and r.headers["X-Content-Type-Options"] == "nosniff"
            )
            assert (
                r.headers["Referrer-Policy"] == "no-referrer"
                and r.headers["Cache-Control"] == "no-store"
            )
            assert (
                "script-src 'self'" in r.headers["Content-Security-Policy"]
                and "unsafe-inline" not in r.headers["Content-Security-Policy"]
            )
        for name in ("..%2Fapp.js", "router.py", "index.html", "app.js.map"):
            assert c.get("/workbench/assets/" + name).status_code == 404
        assert c.post("/api/workbench/session", json={"profile_id": "admin"}).status_code == 404
        path = "/api/auth/login"
        for bad in ({"profile_id": "root"}, {"profile_id": "alice", "roles": ["admin"]}):
            assert c.post(path, json=bad).status_code == 422
        for hdr in (
            {"Origin": "https://elsewhere.invalid"},
            {"Referer": "http://localhost:8181/"},
            {"Host": "elsewhere.invalid"},
        ):
            assert c.post(path, json={"profile_id": "admin"}, headers=hdr).status_code == 403

        def auth(profile: str) -> dict[str, str]:
            r = c.post(
                path,
                json={"username": profile, "password": "fixture-" + profile},
                headers={"Origin": "http://127.0.0.1:8100"},
            )
            assert r.status_code == 200
            return {"Authorization": "Bearer " + r.json()["access_token"]}

        stage = "/api/workbench/pipelines/stage"
        assert (
            c.post(
                stage, json={"domain_id": "sales", "verified": True}, headers=auth("alice.east")
            ).status_code
            == 403
        )
        headers = auth("admin.gov")
        for ok in (False, True):
            r = c.post(stage, json={"domain_id": "sales", "verified": ok}, headers=headers)
            assert r.status_code == 200 and "atlasdh:staged:" not in r.text
            data = r.json()
            assert data["report"]["masking_verified"] == ok
            swapped = c.post("/api/v1/swaps/shadow", json=data["swap_request"], headers=headers)
            assert swapped.status_code == (200 if ok else 422)
            if not ok:
                assert swapped.json()["reason_code"] == "MASKING_NOT_VERIFIED"
            assert c.get("/api/v1/domains/epochs", headers=headers).json()["sales"] == (
                2 if ok else 1
            )
            cols, rows = rt.warehouse.read_live_table("derived.sales_orders_masked")
            assert sum(
                row[cols.index("amount")] for row in rows if row[cols.index("region")] == "east"
            ) == (320 if ok else 200)


@pytest.mark.parametrize("domain", ["finance", "hr"])
def test_other_domains_can_prepare(tmp_path: Path, domain: str) -> None:
    rt = WorkbenchRuntime(tmp_path, hash_salt=secrets.token_hex(32))
    assert rt.prepare_staging_batch(domain, verified=True).report.masking_verified


@pytest.mark.parametrize(("enabled", "outcome"), [(False, "ALLOW"), (True, "TERMINAL_BLOCK")])
async def test_query_plan_requires_local_opt_in_and_success(enabled: bool, outcome: str) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        request_id = json.loads(request.content)["id"]
        payload = sql_frame(request_id, outcome).json()["result"]["structuredContent"]
        payload["trace_id"], payload["mcp_session_id"] = TRACE, "mcp_" + TRACE
        payload["decision"]["compiled_sql"] = "SELECT id FROM derived.orders LIMIT 10"
        return httpx.Response(200, json=frame(request_id, payload))

    async with DataMcpClient(
        DATA, MINTER, transport=httpx.MockTransport(respond), show_local_query_plan=enabled
    ) as client:
        with pytest.raises(McpSecurityViolationError):
            await client.execute_governed_sql(ALICE, TRACE, sql="SELECT id FROM orders")
