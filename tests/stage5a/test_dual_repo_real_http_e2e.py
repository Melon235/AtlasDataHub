"""Operator CLI and both real HTTP endpoints; local sockets only."""

import json
import os
import secrets
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from threading import Thread
from typing import Any

import httpx
import pytest
import uvicorn
from fastapi.testclient import TestClient
from starlette.types import ASGIApp

from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import McpTargetAudience
from services.control_plane.seed import (
    DEMO_PERSONAS,
    materialize_demo_knowledge_dir,
    seed_control_plane_uow,
)
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import (
    LocalSharedKnowledgeWriter,
    SubprocessAtlasRagSyncRunner,
    stage13_document_id,
)
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import McpEndpointConfig
from tests.stage5a.warehouse import ObservedWarehouse


def port() -> int:
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])
    except PermissionError:
        pytest.skip("loopback unavailable in this sandbox")


@contextmanager
def serve(app: ASGIApp) -> Iterator[str]:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", lifespan="on", ws="none"))
        worker = Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
        worker.start()
        try:
            for _ in range(200):
                if server.started:
                    break
                assert worker.is_alive()
                time.sleep(0.025)
            assert server.started
            yield f"http://127.0.0.1:{sock.getsockname()[1]}"
        finally:
            server.should_exit = True
            worker.join(10)
            assert not worker.is_alive()


@dataclass
class Live:
    api: httpx.Client
    store: InMemoryControlPlaneStore
    warehouse: ObservedWarehouse
    auth: JwtAuthService
    data_url: str
    rag_url: str

    def post(self, persona: str, path: str, body: dict[str, Any], trace: str) -> httpx.Response:
        p = DEMO_PERSONAS[persona]
        token = self.api.post(
            "/api/auth/demo-token",
            json=p.model_dump(
                mode="json", include={"principal_id", "roles", "authorized_domains", "clearance"}
            ),
        )
        token.raise_for_status()
        return self.api.post(
            path,
            json=body,
            headers={
                "Authorization": "Bearer " + token.json()["access_token"],
                "X-Trace-Id": trace,
            },
        )


def executable_path() -> str:
    executable = (
        shutil.which(os.environ.get("ATLASRAG_EXECUTABLE", ""))
        or "/home/melon/projects/AtlasRAG/.worktrees/stage-13-enterprise-mcp/.venv/bin/atlasrag"
    )
    if not os.access(executable, os.X_OK):
        pytest.skip("AtlasRAG Stage 13 CLI unavailable")
    return executable


def test_seed_manifest_and_real_sync_without_network(tmp_path: Path) -> None:
    executable = executable_path()
    materialize_demo_knowledge_dir(tmp_path)
    records = json.loads((tmp_path / ".atlasrag-mcp.json").read_bytes())["documents"]
    assert len(records) == 3
    for doc in records:
        assert doc["document_version"] and doc["acl_principals"] == [doc["domain_id"] + "-reader"]
        assert doc["document_id"] == stage13_document_id(doc["path"])
    assert (
        stage13_document_id("policy.md")
        == "doc_bb7f43120e163e098b8642937b3130f5ae9d7d938cee95d04ab5b6ddd37ca593"
    )
    name = "sales/revenue_policy.md"
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with factory() as u:
        seed_control_plane_uow(u)
        u.commit()
    text = "华东净销售额调整。Formula: SUM(amount - refund_amount)"
    with TestClient(
        create_control_plane_app(
            JwtAuthConfig(signing_secret=secrets.token_hex(32), demo_mode_enabled=True),
            factory,
            knowledge_writer=LocalSharedKnowledgeWriter(tmp_path),
            atlasrag_sync_runner=SubprocessAtlasRagSyncRunner(tmp_path, executable),
        )
    ) as api:
        token = api.post(
            "/api/auth/demo-token",
            json=DEMO_PERSONAS["admin"].model_dump(
                mode="json", include={"principal_id", "roles", "authorized_domains", "clearance"}
            ),
        )
        reply = api.post(
            "/api/v1/knowledge/ingest",
            json=dict(
                domain_id="sales",
                asset_id="sales_policy_asset",
                binding_id="sales_policy_file",
                relative_file_name="revenue_policy.md",
                document_id=stage13_document_id(name),
                document_version="v2",
                content_text=text,
            ),
            headers={
                "Authorization": "Bearer " + token.json()["access_token"],
                "X-Trace-Id": "real_cli_hash",
            },
        )
        assert reply.status_code == 200, reply.text
        receipt = reply.json()["entity"]["sync_receipt"]
    data = (tmp_path / name).read_bytes()
    assert data == text.encode()
    digest = sha256(data).hexdigest()
    with factory() as u:
        assert u.domains.get_domain_epochs(("sales",)) == {"sales": 2}
        assert u.audit_traces.get_by_trace_id("real_cli_hash").rag_revision_ids == (
            receipt["observed_revision_id"],
        )
    # Independently scan a single-document catalog rooted exactly as the MCP catalog.
    root = tmp_path / "reference"
    (root / "sales").mkdir(parents=True)
    (root / name).write_bytes(data)
    peer = subprocess.run(
        [
            executable,
            "sync",
            "--knowledge-dir",
            str(root),
            "--domain",
            "sales",
            "--trace-id",
            "reference_cli",
            "--json",
        ],
        capture_output=True,
        check=True,
        timeout=10,
        env={"LANG": "C.UTF-8", "PATH": os.defpath},
    )
    expected = json.loads(peer.stdout)
    assert receipt["observed_revision_id"] == expected["revision_id"]
    assert receipt["observed_content_hash"] == expected["content_hash"] == digest


@pytest.fixture(scope="module")
def live(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Live]:
    executable = executable_path()
    rag_port = port()
    root = tmp_path_factory.mktemp("stage5a")
    materialize_demo_knowledge_dir(root)
    secret = secrets.token_hex(32)
    auth = JwtAuthConfig(signing_secret=secret, demo_mode_enabled=True)
    store = InMemoryControlPlaneStore()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with factory() as u:
        seed_control_plane_uow(u)
        u.commit()
    rag_url = f"http://127.0.0.1:{rag_port}/mcp"
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "LANG": "C.UTF-8",
        "HOME": str(root.parent),
        **{
            "ATLASRAG_MCP_" + k: v
            for k, v in dict(
                ENABLED="true",
                AUTH_MODE="HS256_SHARED_SECRET",
                HS256_SECRET=secret,
                ISSUER="atlas-control-plane",
                AUDIENCE="atlas-rag-mcp",
                DOMAINS_CLAIM="authorized_domains",
                CLEARANCE_CLAIM="clearance",
                ROLES_CLAIM="roles",
                PRINCIPAL_ID_CLAIM="principal_id",
                MAX_TOKEN_TTL_SECONDS="300",
            ).items()
        },
    }
    with ExitStack() as stack:
        log = stack.enter_context((root.parent / "rag-server.log").open("wb"))
        proc = subprocess.Popen(
            [
                executable,
                "mcp-serve",
                "--host",
                "127.0.0.1",
                "--port",
                str(rag_port),
                "--knowledge-dir",
                str(root),
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
        )

        def stop() -> None:
            proc.terminate()
            try:
                proc.wait(8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(3)

        stack.callback(stop)
        for _ in range(200):
            assert proc.poll() is None, "Stage 13 CLI failed to start"
            try:
                with socket.create_connection(("127.0.0.1", rag_port), timeout=0.15):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("Stage 13 CLI startup deadline exceeded")
        warehouse = ObservedWarehouse()
        data_url = stack.enter_context(
            serve(create_data_mcp_app(auth, uow_factory=factory, warehouse_executor=warehouse))
        )
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        mp.setenv("DATA_MCP_URL", data_url + "/mcp")
        mp.setenv("ATLASRAG_MCP_URL", rag_url)
        cp = stack.enter_context(
            serve(
                create_control_plane_app(
                    auth,
                    factory,
                    knowledge_writer=LocalSharedKnowledgeWriter(root),
                    atlasrag_sync_runner=SubprocessAtlasRagSyncRunner(root, executable),
                )
            )
        )
        api = stack.enter_context(httpx.Client(base_url=cp, timeout=15, trust_env=False))
        yield Live(api, store, warehouse, JwtAuthService(auth), data_url + "/mcp", rag_url)


QUERY = "/api/v1/assistant/query"
QUESTION = "华东销售额 east_region_revenue revenue_policy"


def test_real_dual_repo_loopback_sales(live: Live) -> None:
    response = live.post(
        "alice",
        QUERY,
        {"question": QUESTION, "include_lineage_asset_id": "orders_masked"},
        "real_sales_question",
    )
    assert response.status_code == 200, response.text
    r = response.json()
    assert r["status"] == "OK", r
    assert r["sql_panel"]["rows"] == [[200.0]] and r["sql_panel"]["applied_limit"] == 1000
    assert any(
        "region" in sql and "'east'" in sql and "OFFSET 0" in sql and "LIMIT 1000" in sql
        for sql in live.warehouse.compiled
    )
    assert r["rag_evidence"][0]["citation_id"] == "L1" and r["web_invoked"] is False
    assert (
        r["max_conflict_severity"] == "CRITICAL" and r["lineage_summary"]["redacted_node_count"] > 0
    )
    with InMemoryControlPlaneUnitOfWork(live.store) as u:
        assert u.audit_traces.get_by_trace_id(r["trace_id"]).local_citation_ids == ("L1",)


async def test_real_dual_repo_loopback_isolation(live: Live) -> None:
    for domain in ("finance", "hr"):
        r = live.post(
            "alice",
            QUERY,
            {"question": QUESTION, "requested_domains": [domain]},
            "real_deny_" + domain,
        ).json()
        assert r["status"] == "DENIED" and not r["rag_evidence"] and r["sql_panel"] is None
    p = DEMO_PERSONAS["alice"]
    async with (
        AtlasRagMcpClient(
            McpEndpointConfig(endpoint_url=live.rag_url, target_audience=McpTargetAudience.RAG_MCP),
            live.auth,
        ) as rag,
        DataMcpClient(
            McpEndpointConfig(
                endpoint_url=live.data_url, target_audience=McpTargetAudience.DATA_MCP
            ),
            live.auth,
        ) as data,
    ):
        evidence = await rag.search_domain_docs(
            principal=p, trace_id="real_rag_scope", query="利润率 薪资", requested_domains=["sales"]
        )
        assert evidence.status in {"EMPTY", "OK"} and all(
            e.domain_id == "sales" for e in evidence.evidence_items
        )
        assets = await data.list_authorized_assets(p, "real_data_scope")
        assert assets.assets and all(a.domain_id == "sales" for a in assets.assets)
        for name in ("payroll_masked_v1", "revenue_ledger_masked"):
            schema = await data.describe_asset_schema(p, "real_schema_scope", asset_id=name)
            assert schema.status == "DENIED" and schema.asset is None


def test_real_dual_repo_loopback_terminal(live: Live) -> None:
    r = live.post(
        "alice",
        QUERY,
        {"question": QUESTION, "sql_override": "SELECT * FROM raw_restricted.hr_payroll"},
        "real_terminal_trace",
    ).json()
    assert r["status"] == "TERMINAL_BLOCK" and r["attempts"] == 1 and r["retry_budget"] == 0
    assert not r["rag_evidence"] and not r["conflict_alerts"] and not r["sql_panel"]["rows"]
    assert "hr_payroll" not in json.dumps(r)
    with InMemoryControlPlaneUnitOfWork(live.store) as u:
        assert u.audit_traces.get_by_trace_id(r["trace_id"]).retry_class == "TERMINAL_BLOCK"


def test_real_dual_repo_loopback_sync(live: Live) -> None:
    before = live.post("alice", QUERY, {"question": QUESTION}, "real_before_sync").json()
    text = "华东销售额 east_region_revenue revenue_policy 新版折让规则。\nFormula: SUM(amount - refund_amount)\n"
    receipt = live.post(
        "admin",
        "/api/v1/knowledge/ingest",
        dict(
            domain_id="sales",
            asset_id="sales_policy_asset",
            binding_id="sales_policy_file",
            document_id=stage13_document_id("sales/revenue_policy.md"),
            document_version="v2",
            relative_file_name="revenue_policy.md",
            content_text=text,
        ),
        "real_admin_ingest",
    )
    assert receipt.status_code == 200, receipt.text
    sync = receipt.json()["entity"]["sync_receipt"]
    after = live.post(
        "alice", QUERY, {"question": QUESTION, "bypass_cache": True}, "real_after_sync"
    ).json()
    item = after["rag_evidence"][0]
    assert item["revision_id"] != before["rag_evidence"][0]["revision_id"]
    assert (
        item["revision_id"] == sync["observed_revision_id"]
        and item["content_hash"] == sync["observed_content_hash"]
    )
    assert "新版折让规则" in item["content"]
