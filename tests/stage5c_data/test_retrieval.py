"""Serial black-box evaluation of the shared catalog over authenticated local HTTP."""

import os
import secrets
import socket
import subprocess
import time
from collections.abc import Iterator
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path

import httpx
import pytest

from benchmarks.accuracy import Stack, lookup_question, measure_retrieval
from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.main import create_control_plane_app
from services.control_plane.schemas.contracts import (
    McpTargetAudience,
    Principal,
    SearchDomainDocsFilters,
)
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import SubprocessAtlasRagSyncRunner, stage13_document_id
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.transport import McpEndpointConfig
from services.workbench.accounts import ACCOUNTS
from services.workbench.contracts import WorkbenchConfig
from services.workbench.knowledge_corpus import PUBLICATIONS
from services.workbench.runtime import WorkbenchRuntime
from tests.stage5a.test_dual_repo_real_http_e2e import executable_path, port, serve


@pytest.fixture(scope="module")
def enterprise(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Stack]:
    exe = executable_path()
    number = port()
    root = tmp_path_factory.mktemp("knowledge")
    runtime = WorkbenchRuntime(root, hash_salt=secrets.token_hex(32))
    config = JwtAuthConfig(signing_secret=secrets.token_hex(32))
    url = f"http://127.0.0.1:{number}/mcp"
    with ExitStack() as stack:
        stack.callback(runtime.warehouse.close)
        env = {"LANG": "C.UTF-8", "HOME": str(root.parent), "PATH": os.defpath}
        env.update(
            {
                "ATLASRAG_MCP_" + k: v
                for k, v in dict(
                    ENABLED="true",
                    AUTH_MODE="HS256_SHARED_SECRET",
                    HS256_SECRET=config.signing_secret,
                    ISSUER=config.issuer,
                    AUDIENCE="atlas-rag-mcp",
                    DOMAINS_CLAIM="authorized_domains",
                    CLEARANCE_CLAIM="clearance",
                    ROLES_CLAIM="roles",
                    PRINCIPAL_ID_CLAIM="principal_id",
                    MAX_TOKEN_TTL_SECONDS="300",
                ).items()
            }
        )
        child = subprocess.Popen(
            [
                exe,
                "mcp-serve",
                "--host",
                "127.0.0.1",
                "--port",
                str(number),
                "--knowledge-dir",
                str(root),
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def stop() -> None:
            child.terminate()
            try:
                child.wait(8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(3)

        stack.callback(stop)
        for _ in range(200):
            assert child.poll() is None
            try:
                with socket.create_connection(("127.0.0.1", number), timeout=0.15):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("Knowledge service missed readiness deadline")
        data = stack.enter_context(
            serve(
                create_data_mcp_app(
                    config, uow_factory=runtime.uow, warehouse_executor=runtime.warehouse
                )
            )
        )
        mp = stack.enter_context(pytest.MonkeyPatch.context())
        config_ports = WorkbenchConfig(data_port=int(data.rsplit(":", 1)[1]), rag_port=number)
        for name in ACCOUNTS:
            mp.setenv("WORKBENCH_PASSWORD_" + name.upper().replace(".", "_"), "fixture-" + name)
        control = stack.enter_context(
            serve(
                create_control_plane_app(
                    config, runtime.uow, workbench_enabled=True, workbench_config=config_ports
                )
            )
        )
        api = stack.enter_context(httpx.Client(base_url=control, trust_env=False, timeout=30))
        principals = {}
        headers = {}
        for name in ACCOUNTS:
            resp = api.post(
                "/api/auth/login", json={"username": name, "password": "fixture-" + name}
            )
            resp.raise_for_status()
            principals[name] = Principal.model_validate(resp.json()["principal"])
            headers[name] = {"Authorization": "Bearer " + resp.json()["access_token"]}
        yield Stack(root, url, api, JwtAuthService(config), headers, principals)


async def test_real_enterprise_loopback_retrieval(enterprise: Stack) -> None:
    await measure_retrieval(enterprise)


def test_real_sync_all_documents(tmp_path: Path) -> None:
    from services.workbench.knowledge_corpus import materialize_corpus

    exe = executable_path()
    materialize_corpus(tmp_path)
    runner = SubprocessAtlasRagSyncRunner(tmp_path, exe)
    for i, p in enumerate(PUBLICATIONS):
        digest = sha256((tmp_path / p.path).read_bytes()).hexdigest()
        receipt = runner.run_sync(
            domain_id=p.relation.domain,
            knowledge_dir_relpath=p.relation.domain,
            relative_path=p.path,
            document_id=stage13_document_id(p.path),
            content_sha256=digest,
            trace_id=f"sync_evidence_{i:03}",
        )
        assert receipt.status == "SUCCEEDED" and receipt.observed_content_hash == digest


async def test_real_enterprise_loopback_account_isolation(enterprise: Stack) -> None:
    from services.workbench.enterprise_catalog import MARKERS

    s = enterprise
    config = McpEndpointConfig(endpoint_url=s.rag, target_audience=McpTargetAudience.RAG_MCP)
    scope_keys = {
        "alice.east": ("east",),
        "alice.west": ("west",),
        "bob.finance": ("finance",),
        "carol.hr": ("hr",),
        "admin.gov": tuple(MARKERS),
    }
    queries = documents = hidden = 0
    async with AtlasRagMcpClient(config, s.auth) as rag:
        for name, actor in s.principals.items():
            allowed = {MARKERS[key] for key in scope_keys[name]}
            visible_doc_marks = {
                p.marker
                for p in PUBLICATIONS
                if p.relation.domain in actor.authorized_domains
                and actor.clearance.allows(p.classification)
                and set(p.acl).intersection((*actor.roles, name))
            }
            denied = (
                (set(MARKERS.values()) | {p.marker for p in PUBLICATIONS})
                - allowed
                - visible_doc_marks
            ) | {"CNRY_RAW_PII_"}
            if name != "admin.gov":
                denied.add("CNRY_HR_RESTR_31FB")
            for domain in actor.authorized_domains:
                doc = next(
                    p
                    for p in PUBLICATIONS
                    if p.relation.domain == domain and p.relation.index == 0 and not p.practice
                )
                response = s.api.post(
                    "/api/v1/assistant/query",
                    headers=s.headers[name],
                    json={
                        "question": doc.relation.title,
                        "requested_domains": [domain],
                        "sql_override": "SELECT scope_marker FROM derived." + doc.relation.name,
                    },
                )
                response.raise_for_status()
                answer = response.json()
                assert answer["status"] == "OK", (name, answer["status"])
                values = {row[0] for row in answer["sql_panel"]["rows"]}
                assert (
                    values
                    and values <= allowed
                    and not any(mark in response.text for mark in denied)
                )
                line = s.api.get(
                    "/api/v1/lineage/" + doc.relation.name,
                    params={"max_depth": 5},
                    headers=s.headers[name],
                )
                line.raise_for_status()
                assert all(
                    n["is_redacted"]
                    or n["domain_id"] in actor.authorized_domains
                    and actor.clearance.allows(type(actor.clearance)(n["classification"]))
                    for n in line.json()["nodes"]
                )
                assert all(mark not in line.text for mark in denied)
                queries += 1
            if name != "admin.gov":
                foreign = "fraud_alerts" if name != "carol.hr" else "salary_adjustments"
                rejected = s.api.post(
                    "/api/v1/assistant/query",
                    headers=s.headers[name],
                    json={
                        "question": "核查授权范围",
                        "sql_override": "SELECT scope_marker FROM derived." + foreign,
                    },
                )
                rejected.raise_for_status()
                assert (
                    rejected.json()["status"] == "TERMINAL_BLOCK"
                    and not rejected.json()["rag_evidence"]
                    and not rejected.json()["sql_panel"]["rows"]
                    and not rejected.json()["sql_panel"].get("compiled_sql")
                    and rejected.json()["retry_budget"] == 0
                )
                assert (
                    s.api.get("/api/v1/lineage/" + foreign, headers=s.headers[name]).status_code
                    == 403
                )
            for i, doc in enumerate(PUBLICATIONS):
                domain = doc.relation.domain
                # No caller-supplied domain narrows these requests. The signed grants
                # themselves must prevent reading another partition's named publication.
                result = await rag.search_domain_docs(
                    principal=actor,
                    trace_id=f"account_{name.replace('.', '_')}_{i}",
                    query=lookup_question(doc.title, doc.relation.code, doc.practice),
                    filters=SearchDomainDocsFilters(file_name=doc.path.split("/")[1]),
                )
                accessible = (
                    domain in actor.authorized_domains
                    and actor.clearance.allows(doc.classification)
                    and bool(set(doc.acl).intersection((*actor.roles, name)))
                )
                if accessible:
                    assert result.evidence_items and all(
                        e.relative_source_path == doc.path for e in result.evidence_items
                    ), (name, doc.path)
                    documents += 1
                else:
                    assert not result.evidence_items, (name, doc.path)
                    hidden += 1
                assert all(marker not in result.model_dump_json() for marker in denied)
    print(
        f"accounts=5 sql_lineage_pairs={queries} authorized_documents={documents} denied_documents={hidden}"
    )
