import socket
from contextlib import ExitStack
from typing import Any

import httpx
import pytest

from scripts.run_workbench import WorkbenchStack, executable_path


def test_real_workbench_fullstack_loopback() -> None:
    try:
        executable_path()
    except RuntimeError:
        pytest.skip("本地知识服务可执行文件不可用")
    with ExitStack() as socks:
        ports = []
        for _ in range(4):
            try:
                sock = socks.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
            except PermissionError:
                pytest.skip("loopback unavailable in this sandbox")
            ports.append(sock.getsockname()[1])
    stack = WorkbenchStack(
        control_port=ports[0], data_port=ports[1], rag_port=ports[2], dagster_port=ports[3]
    )
    with stack, httpx.Client(base_url=stack.url, trust_env=False, timeout=20) as c:
        assert c.get("/").status_code == 200
        assert httpx.get(f"http://127.0.0.1:{ports[3]}/server_info", trust_env=False).is_success

        def auth(name: str) -> dict[str, str]:
            r = c.post(
                "/api/auth/login",
                json={"username": name, "password": "fixture-" + name},
                headers={"Origin": stack.url},
            )
            r.raise_for_status()
            return {"Authorization": "Bearer " + r.json()["access_token"]}

        alice, bob, admin = (auth(name) for name in ("alice.east", "bob.finance", "admin.gov"))

        def query(
            headers: dict[str, str],
            q: str = "华东销售额 east_region_revenue revenue_policy",
            **fields: object,
        ) -> dict[str, Any]:
            r = c.post("/api/v1/assistant/query", json={"question": q, **fields}, headers=headers)
            r.raise_for_status()
            return dict(r.json())

        r = query(alice)
        assert (
            r["status"] == "OK"
            and r["sql_panel"]["rows"] == [[200]]
            and r["max_conflict_severity"] == "CRITICAL"
        ), r
        governed = r["sql_panel"]["compiled_sql"]
        assert (
            "region" in governed
            and "'east'" in governed
            and "OFFSET 0" in governed
            and "LIMIT" in governed
        )
        assert r["rag_evidence"][0]["citation_id"] == "L1" and r["web_invoked"] is False
        assert query(alice)["sql_panel"]["cache_hit"]
        assert query(alice, "财务净经营利润率")["status"] == "DENIED"
        assert query(bob, "财务净经营利润率")["sql_panel"]["rows"] == [[20]]
        block = query(alice, sql_override="SELECT * FROM raw_restricted.hr_payroll")
        assert (
            block["status"] == "TERMINAL_BLOCK"
            and block["retry_budget"] == 0
            and not block["rag_evidence"]
        )
        for caller, root in (
            (alice, "sales_orders_masked"),
            (admin, "finance_revenue_ledger_masked"),
        ):
            line = c.get(f"/api/v1/lineage/{root}?max_depth=4", headers=caller)
            if caller == alice:
                assert line.json()["redacted_node_count"] > 0 and "raw_restricted" not in line.text
            else:
                assert (
                    "raw_restricted.hr_payroll" in line.text
                    and "staging_derived.sales_orders_masked_staging" in line.text
                )
            assert c.get(f"/api/v1/lineage/{root}/impact?max_depth=4", headers=caller).is_success
        assert c.post("/api/auth/logout", headers=alice).status_code == 204
        assert c.get("/api/auth/me", headers=alice).status_code == 401
        west = auth("alice.west")
        west_query = query(west)
        assert (
            west_query["sql_panel"]["rows"] == [[700]] and not west_query["sql_panel"]["cache_hit"]
        )
        assert "'west'" in west_query["sql_panel"]["compiled_sql"]
        assert query(west)["sql_panel"]["cache_hit"]
        alice = auth("alice.east")
        assert c.get("/console").is_success
        for verified in (False, True):
            batch = c.post(
                "/api/workbench/pipelines/stage",
                json={"domain_id": "sales", "verified": verified},
                headers=admin,
            ).json()
            response = c.post("/api/v1/swaps/shadow", json=batch["swap_request"], headers=admin)
            assert response.status_code == (200 if verified else 422)
        changed = query(alice)
        assert not changed["sql_panel"]["cache_hit"] and changed["sql_panel"]["rows"] == [[320]]
        cfg = c.get("/api/workbench/config", headers=admin).json()
        content = (
            "华东销售额 east_region_revenue 渠道返利新口径。Formula: SUM(amount - refund_amount)"
        )
        rec = c.post(
            "/api/v1/knowledge/ingest",
            headers=admin,
            json={
                "domain_id": "sales",
                "asset_id": "sales_policy_asset",
                "binding_id": "sales_policy_file",
                "document_id": cfg["sales_document_id"],
                "relative_file_name": "revenue_policy.md",
                "document_version": "v2",
                "content_text": content,
            },
        )
        rec.raise_for_status()
        receipt = rec.json()["entity"]
        assert receipt["new_domain_epoch"] == 3
        evidence = query(alice)["rag_evidence"]
        assert any(
            e["revision_id"] == receipt["sync_receipt"]["observed_revision_id"]
            and "渠道返利" in e["content"]
            for e in evidence
        )
        assert c.post("/api/v1/admin/accounts/alice.east/revoke", headers=admin).is_success
        assert c.get("/api/auth/me", headers=alice).status_code == 401
        assert c.get("/api/auth/me", headers=west).is_success
        audits = c.get("/api/v1/audit?limit=50", headers=admin).json()
        assert any(
            a["trace_id"] == block["trace_id"] and a["retry_class"] == "TERMINAL_BLOCK"
            for a in audits
        )
    assert all(p.poll() is not None for p in stack.processes)
    assert all(not t.is_alive() for t in stack.threads) and not stack.root.exists()
