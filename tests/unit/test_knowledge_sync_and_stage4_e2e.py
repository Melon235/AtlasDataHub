"""Real filesystem, controlled CLI boundary, transactional recovery and Stage 4 closure."""

import asyncio
import base64
import hashlib
import json
import os
import subprocess
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from starlette.types import Receive, Scope, Send

from scripts.check_import_boundaries import check_repository
from services.control_plane.main import create_control_plane_app
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityNotFoundError,
    PersistenceError,
)
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.schemas.contracts import ClearanceLevel, ColumnMaskingRule
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.knowledge_sync_service import (
    MAX_BYTES,
    AtlasRagSyncReceipt,
    KnowledgeDocumentIngestRequest,
    KnowledgeSyncError,
    KnowledgeSyncService,
)
from services.data_mcp.server import create_data_mcp_app
from services.knowledge_sync.bridge import (
    InMemoryAtlasRagSyncRunner,
    LocalSharedKnowledgeWriter,
    SubprocessAtlasRagSyncRunner,
)
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator, DualMcpFanOutRequest
from tests.unit.test_data_mcp_concurrency import Harness
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import (
    ALICE,
    DATA,
    MINTER,
    RAG,
    RagPeer,
    evidence,
    rag_payload,
)
from tests.unit.test_governance_api import headers
from tests.unit.test_repositories_uow import audit, domain, metric

URL = "/api/v1/knowledge/ingest"
TRACE = "ingest_stage_04"
WRITER = ALICE.model_copy(update={"roles": ("data_steward",)})
DOC = "净收入口径\nFormula: SUM(amount - refund_amount)"
DIGEST = hashlib.sha256(DOC.encode()).hexdigest()
ARGS = dict(
    domain_id="sales",
    knowledge_dir_relpath="sales",
    relative_path="sales/docs/metric.md",
    document_id="doc",
    content_sha256=DIGEST,
    trace_id=TRACE,
)


def request(**kwargs: Any) -> KnowledgeDocumentIngestRequest:
    return KnowledgeDocumentIngestRequest.model_validate(
        dict(
            domain_id="sales",
            asset_id="docasset",
            binding_id="docbinding",
            document_id="doc",
            document_version="v2",
            relative_file_name="docs/metric.md",
            content_text=DOC,
        )
        | kwargs
    )


class Runner(InMemoryAtlasRagSyncRunner):
    def __init__(self) -> None:
        self.calls = 0
        self.mode = "success"

    def run_sync(self, **kwargs: str) -> AtlasRagSyncReceipt:
        self.calls += 1
        if self.mode == "fail":
            raise KnowledgeSyncError("ATLASRAG_SYNC_FAILED")
        if self.mode == "timeout":
            raise KnowledgeSyncError("ATLASRAG_SYNC_TIMEOUT")
        result = super().run_sync(**kwargs)
        return (
            result.model_copy(update={"observed_content_hash": "0" * 64})
            if self.mode == "mismatch"
            else result
        )


class Setup:
    def __init__(self, root: Path) -> None:
        self.store = InMemoryControlPlaneStore()
        self.root = root
        self.writer = LocalSharedKnowledgeWriter(root)
        self.runner = Runner()
        self.service = KnowledgeSyncService(self.uow, self.writer, self.runner)
        with self.uow() as u:
            for d in ("sales", "hr"):
                u.domains.create(domain(d))
            u.commit()

    def uow(self) -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(self.store)

    def epoch(self) -> int:
        with self.uow() as u:
            return u.domains.get_domain_epochs(("sales",))["sales"]

    @contextmanager
    def client(self) -> Iterator[TestClient]:
        with TestClient(
            create_control_plane_app(
                AUTH, self.uow, knowledge_writer=self.writer, atlasrag_sync_runner=self.runner
            )
        ) as client:
            yield client


@pytest.fixture
def setup(tmp_path: Path) -> Setup:
    root = tmp_path / "shared"
    root.mkdir()
    return Setup(root)


@pytest.mark.parametrize(
    "path",
    [
        "../escape.md",
        "/etc/passwd",
        "sub\\..\\x.md",
        ".env.md",
        "dir/.foo/doc.md",
        "foo.py",
        "x.sh",
        "sub/./doc.md",
        "a//b.md",
        "bad\x00.md",
        "bad\n.md",
        "-flag.md",
        "C:/x.md",
    ],
)
def test_invalid_path_is_rejected_at_http_boundary(setup: Setup, path: str) -> None:
    with setup.client() as c:
        r = c.post(
            URL,
            json=request().model_dump() | {"relative_file_name": path},
            headers=headers(c, domains=("sales",)),
        )
        assert r.status_code == 422 and r.json() == {
            "status": "DENIED",
            "reason_code": "INVALID_KNOWLEDGE_PATH",
        }
    assert not list(setup.root.iterdir()) and setup.runner.calls == 0 and setup.epoch() == 1


@pytest.mark.parametrize("kind", ["directory", "file", "loop", "configured_root", "hardlink"])
def test_symlinks_and_linked_inodes_fail_closed(setup: Setup, kind: str) -> None:
    outside = setup.root.parent / "outside"
    outside.mkdir()
    secret = outside / "metric.md"
    secret.write_bytes(b"private")
    target = setup.root / "sales/docs/metric.md"
    if kind == "configured_root":
        alias = setup.root.parent / "link"
        alias.symlink_to(setup.root)
        setup.service = KnowledgeSyncService(
            setup.uow, LocalSharedKnowledgeWriter(alias), setup.runner
        )
    elif kind == "directory":
        target.parent.parent.mkdir()
        target.parent.symlink_to(outside)
    else:
        target.parent.mkdir(parents=True)
        if kind == "hardlink":
            os.link(secret, target)
        else:
            target.symlink_to(target if kind == "loop" else secret)
    with pytest.raises(KnowledgeSyncError, match="^INVALID_KNOWLEDGE_PATH$"):
        setup.service.ingest_document(WRITER, request(), TRACE)
    assert secret.read_bytes() == b"private" and list(outside.iterdir()) == [secret]
    assert setup.runner.calls == 0 and setup.epoch() == 1


@pytest.mark.parametrize(
    "change",
    [
        {"content_text": None},
        {"content_text": ""},
        {"content_base64": "cQ=="},
        {"content_text": None, "content_base64": "???"},
        {"content_text": "bad\0text"},
    ],
)
def test_bad_payload(change: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        request(**change)


def test_decoded_size_bound_for_text_and_binary() -> None:
    with pytest.raises(ValidationError):
        request(content_text="汉" * (MAX_BYTES // 3 + 1))
    encoded = base64.b64encode(b"x" * (MAX_BYTES + 1)).decode()
    with pytest.raises(ValidationError):
        request(content_text=None, content_base64=encoded)
    assert (
        request(
            relative_file_name="data.pdf", content_text=None, content_base64="AAEC"
        ).content_bytes()
        == b"\x00\x01\x02"
    )


@pytest.mark.parametrize(
    ("mode", "code"),
    [
        ("timeout", "ATLASRAG_SYNC_TIMEOUT"),
        ("failed", "ATLASRAG_SYNC_FAILED"),
        ("absent", "ATLASRAG_SYNC_FAILED"),
        ("invalid", "ATLASRAG_SYNC_FAILED"),
        ("missing", "ATLASRAG_SYNC_FAILED"),
        ("mismatch", "SYNC_REVISION_MISMATCH"),
        ("ok", ""),
    ],
)
def test_cli_boundary(tmp_path: Path, mode: str, code: str) -> None:
    (tmp_path / "sales/docs").mkdir(parents=True)
    (tmp_path / "sales/docs/metric.md").write_text(DOC)

    def fake(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[bytes]:
        assert argv[:3] == ["atlasrag", "sync", "--knowledge-dir"] and Path(argv[3]).samefile(
            tmp_path / "sales"
        )
        assert argv[4:] == ["--domain", "sales", "--trace-id", TRACE, "--json"]
        assert kw["shell"] is False and kw["timeout"] == 3 and kw["stderr"] == subprocess.DEVNULL
        if mode == "timeout":
            raise subprocess.TimeoutExpired("sensitive path", 3)
        if mode == "absent":
            raise FileNotFoundError(str(tmp_path))
        result = {"revision_id": "r2", "content_hash": DIGEST, "sync_id": "sync_test"}
        if mode == "missing":
            del result["revision_id"]
        if mode == "mismatch":
            result["content_hash"] = "1" * 64
        kw["stdout"].write(b"garbage" if mode == "invalid" else json.dumps(result).encode())
        return subprocess.CompletedProcess(
            argv, 1 if mode == "failed" else 0, stderr=b"sensitive stderr"
        )

    runner = SubprocessAtlasRagSyncRunner(tmp_path, timeout_seconds=3, runner=fake)
    if code:
        with pytest.raises(KnowledgeSyncError, match=f"^{code}$"):
            runner.run_sync(**ARGS)
    else:
        receipt = runner.run_sync(**ARGS)
        assert receipt.observed_revision_id == "r2" and receipt.observed_content_hash == DIGEST
        assert str(tmp_path) not in receipt.model_dump_json()


@pytest.mark.parametrize(
    "bad", ["atlasrag --other", "/tmp/tool;bad", "$(bad)", "--flag", "../bad/tool"]
)
def test_bad_executable(tmp_path: Path, bad: str) -> None:
    with pytest.raises(KnowledgeSyncError):
        SubprocessAtlasRagSyncRunner(tmp_path, executable=bad)


@pytest.mark.parametrize("field", ["domain_id", "trace_id", "knowledge_dir_relpath"])
def test_option_injection_rejected(tmp_path: Path, field: str) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        pytest.fail("CLI invoked")

    with pytest.raises(KnowledgeSyncError):
        SubprocessAtlasRagSyncRunner(tmp_path, runner=forbidden).run_sync(
            **(ARGS | {field: "--option"})
        )


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("mode", ["fail", "timeout", "mismatch", "commit"])
def test_failure_restores_old_generation(setup: Setup, existing: bool, mode: str) -> None:
    dest = setup.root / ARGS["relative_path"]
    if existing:
        dest.parent.mkdir(parents=True)
        dest.write_bytes(b"version one")
        old = dest.stat().st_ino
    if mode == "commit":

        class Broken(InMemoryControlPlaneUnitOfWork):
            def commit(self) -> None:
                raise PersistenceError()

        setup.service = KnowledgeSyncService(
            lambda: Broken(setup.store), setup.writer, setup.runner
        )
    else:
        setup.runner.mode = mode
    with pytest.raises(PersistenceError if mode == "commit" else KnowledgeSyncError):
        setup.service.ingest_document(WRITER, request(), TRACE)
    if existing:
        assert (
            dest.read_bytes() == b"version one"
            and dest.stat().st_ino == old
            and list(dest.parent.iterdir()) == [dest]
        )
    else:
        assert not list(setup.root.iterdir())
    assert setup.epoch() == 1 and setup.runner.calls == 1
    with setup.uow() as u:
        assert u.audit_traces.get_idempotency_record(TRACE) is None
        with pytest.raises(EntityNotFoundError):
            u.data_assets.get_by_id("docasset")
        with pytest.raises(EntityNotFoundError):
            u.asset_bindings.get_by_id("docbinding")


@pytest.mark.parametrize("role", ["data_steward", "pipeline_worker"])
def test_ingest_http_audit_and_replay(setup: Setup, role: str) -> None:
    with setup.client() as c:
        token = headers(c, role, domains=("sales",)) | {"X-Trace-Id": TRACE}
        raw = request().model_dump()
        r = c.post(URL, headers=token, json=raw)
        assert r.status_code == 200, r.text
        assert r.headers["X-Idempotent-Replay"] == "false"
        result = r.json()["entity"]
        assert (result["previous_domain_epoch"], result["new_domain_epoch"]) == (1, 2)
        assert (
            result["asset"]["asset_type"] == "KNOWLEDGE_DOC"
            and result["binding"]["masking_pushed_down"]
            and result["web_invoked"] is False
        )
        revision = result["sync_receipt"]["observed_revision_id"]
        dest = setup.root / result["file_receipt"]["relative_path"]
        inode = dest.stat().st_ino
        repeat = c.post(URL, headers=token, json=raw)
        assert repeat.json() == r.json() and repeat.headers["X-Idempotent-Replay"] == "true"
        assert dest.read_text() == DOC and dest.stat().st_ino == inode and setup.runner.calls == 1
        for h, body in [
            (token, raw | {"document_version": "v3"}),
            (headers(c, role, domains=("sales",), owner="another") | {"X-Trace-Id": TRACE}, raw),
        ]:
            conflict = c.post(URL, headers=h, json=body)
            assert (
                conflict.status_code == 409
                and conflict.json()["reason_code"] == "IDEMPOTENCY_CONFLICT"
            )
        assert (
            c.post(URL, json=raw, headers=headers(c, "analyst", domains=("sales",))).status_code
            == 403
        )
        assert c.post(URL, json=raw, headers=headers(c, role, domains=("hr",))).status_code == 403
    with setup.uow() as u:
        assert u.data_assets.get_by_id("docasset").asset_type == "KNOWLEDGE_DOC"
        assert u.asset_bindings.get_by_id("docbinding").knowledge_revision_id == revision
        a = u.audit_traces.get_by_trace_id(TRACE)
        assert (
            a.rag_revision_ids == (revision,)
            and a.action == "ingest_domain_knowledge"
            and a.web_invoked is False
        )
    assert setup.epoch() == 2 and setup.runner.calls == 1


def test_skipped_and_republished_epoch(setup: Setup) -> None:
    first = setup.service.ingest_document(WRITER, request(trigger_sync=False), TRACE)
    assert (
        first.entity.sync_receipt.status == "SKIPPED"
        and first.entity.sync_receipt.observed_revision_id == "rev_" + DIGEST[:16]
    )
    assert int(setup.runner.calls) == 0
    result = setup.service.ingest_document(
        WRITER,
        request(classification=ClearanceLevel.PUBLIC_INTERNAL, content_text="new"),
        "another_trace",
    )
    assert (
        result.entity.previous_domain_epoch == 2
        and result.entity.new_domain_epoch == 3
        and setup.epoch() == 3
    )
    assert setup.runner.calls == 1


def test_concurrent_replay_across_writer_instances(setup: Setup) -> None:
    barrier = Barrier(12)

    def ingest(i: int) -> bool:
        service = KnowledgeSyncService(
            setup.uow, LocalSharedKnowledgeWriter(setup.root), setup.runner
        )
        barrier.wait(5)
        return service.ingest_document(WRITER, request(), TRACE).idempotent_replay

    with ThreadPoolExecutor(max_workers=12) as workers:
        answers = list(workers.map(ingest, range(12)))
    assert answers.count(False) == 1 and answers.count(True) == 11
    assert setup.runner.calls == 1 and setup.epoch() == 2


@pytest.mark.parametrize("mode", ["transient", "ack_lost"])
def test_retry_and_commit_outcome_resolution(setup: Setup, mode: str) -> None:
    attempts = 0

    class Flaky(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            nonlocal attempts
            attempts += 1
            if mode == "transient" and attempts == 1:
                raise ConcurrentWriteConflictError()
            super().commit()
            if mode == "ack_lost":
                raise PersistenceError()

    svc = KnowledgeSyncService(lambda: Flaky(setup.store), setup.writer, setup.runner)
    result = svc.ingest_document(WRITER, request(), TRACE)
    assert result.entity.new_domain_epoch == setup.epoch() == 2 and setup.runner.calls == 1
    assert (setup.root / ARGS["relative_path"]).read_text() == DOC
    assert attempts == (2 if mode == "transient" else 1)


def test_default_config_and_http_error_codes(setup: Setup, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SHARED_KNOWLEDGE_ROOT", raising=False)
    with TestClient(create_control_plane_app(AUTH, setup.uow)) as c:
        resp = c.post(URL, json=request().model_dump(), headers=headers(c, domains=("sales",)))
        assert resp.status_code == 503 and resp.json() == {
            "status": "DENIED",
            "reason_code": "PERSISTENCE_UNCONFIGURED",
        }
        assert c.get("/healthz").status_code == 200
    with setup.client() as c:
        for mode, code, status in [
            ("fail", "ATLASRAG_SYNC_FAILED", 503),
            ("mismatch", "SYNC_REVISION_MISMATCH", 503),
            ("timeout", "ATLASRAG_SYNC_TIMEOUT", 504),
        ]:
            setup.runner.mode = mode
            r = c.post(URL, json=request().model_dump(), headers=headers(c, domains=("sales",)))
            assert r.status_code == status and r.json() == {"status": "DENIED", "reason_code": code}


@pytest.mark.parametrize(
    ("module", "statement"),
    [
        ("services/control_plane/services/knowledge_sync_service.py", "import " + name)
        for name in ("os", "pathlib", "subprocess", "httpx", "psycopg", "mcp")
    ]
    + [
        ("services/knowledge_sync/bridge.py", stmt)
        for stmt in (
            "import atlasrag",
            "import searxng",
            "from .. import warehouse",
            "from services.warehouse import shadow_swap",
        )
    ],
)
def test_import_boundary(tmp_path: Path, module: str, statement: str) -> None:
    p = tmp_path / module
    p.parent.mkdir(parents=True)
    p.write_text(statement)
    assert check_repository(tmp_path)


def test_stage4_ingest_to_local_conflict(tmp_path: Path) -> None:
    h = Harness()
    with h.uow() as u:
        asset = u.data_assets.get_by_id("orders")
        u.data_assets.upsert(
            asset.model_copy(
                update={
                    "schema_columns": (
                        *asset.schema_columns,
                        ColumnMaskingRule(column_name="amount", data_type="numeric"),
                    )
                }
            ),
            audit=audit("seed_columns"),
        )
        u.semantic_metrics.create(
            metric().model_copy(
                update={
                    "metric_code": "net_revenue",
                    "governing_doc_revision_id": "rev_v1",
                    "governing_doc_content_hash": "hash_v1_registered",
                }
            ),
            audit=audit("seed_metric"),
        )
        u.commit()
    sync: dict[str, str] = {}

    def cli(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[bytes]:
        contents = (Path(argv[3]) / "docs/metric.md").read_bytes()
        sync.update(
            revision_id="rev_v2",
            content_hash=hashlib.sha256(contents).hexdigest(),
            sync_id="stage4_sync",
        )
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(sync).encode())

    with TestClient(
        create_control_plane_app(
            AUTH,
            h.uow,
            knowledge_writer=LocalSharedKnowledgeWriter(tmp_path),
            atlasrag_sync_runner=SubprocessAtlasRagSyncRunner(tmp_path, runner=cli),
        )
    ) as cp:
        r = cp.post(
            URL,
            headers=headers(cp, "pipeline_worker", domains=("sales",)) | {"X-Trace-Id": TRACE},
            json=request().model_dump(),
        )
        assert (
            r.status_code == 200
            and r.json()["entity"]["sync_receipt"]["observed_revision_id"] == "rev_v2"
        )
        assert sync["content_hash"] == DIGEST
    app = create_data_mcp_app(AUTH, uow_factory=h.uow, warehouse_executor=h.db)
    fan_trace = "fanout_stage_04"

    async def exercise() -> None:
        barrier = asyncio.Barrier(2)

        class DataWire(httpx.ASGITransport):
            async def handle_async_request(self, r: httpx.Request) -> httpx.Response:
                if json.loads(r.content)["params"]["name"] == "execute_governed_sql":
                    await barrier.wait()
                return await super().handle_async_request(r)

        async def stage13(scope: Scope, receive: Receive, send: Send) -> None:
            await barrier.wait()
            doc = (tmp_path / ARGS["relative_path"]).read_text()
            peer = RagPeer(
                rag_payload()
                | {
                    "trace_id": fan_trace,
                    "evidence_items": [
                        evidence()
                        | {
                            "revision_id": sync["revision_id"],
                            "content_hash": sync["content_hash"],
                            "content": doc,
                        }
                    ],
                },
                sse=True,
            )
            await peer(scope, receive, send)

        async with (
            DataMcpClient(DATA, MINTER, transport=DataWire(app=app)) as d,
            AtlasRagMcpClient(RAG, MINTER, transport=httpx.ASGITransport(app=stage13)) as rag,
        ):
            result = await DualMcpFanOutCoordinator(d, rag).execute(
                ALICE,
                fan_trace,
                DualMcpFanOutRequest(
                    sql="SELECT id FROM orders",
                    metric_domain_id="sales",
                    metric_code="net_revenue",
                    rag_query="净收入",
                ),
            )
        assert (
            result.overall_status == "OK"
            and result.web_invoked is False
            and result.local_citation_ids == ("L1",)
        )
        assert (
            result.sql_response
            and result.sql_response.result
            and result.sql_response.result.rows == (("alice",),)
        )
        (alert,) = result.conflict_alerts
        assert (
            alert.conflict_severity == "CRITICAL"
            and alert.detection_stage == "PHASE_2_FORMULA_SEMANTIC_MISMATCH"
        )
        assert (
            alert.expected_revision_id,
            alert.observed_revision_id,
            alert.observed_content_hash,
            alert.citation_id,
        ) == ("rev_v1", "rev_v2", DIGEST, "L1")

    with TestClient(app) as client:
        assert client.portal
        client.portal.call(exercise)


def test_document_and_path_ownership_and_current_replay_clearance(setup: Setup) -> None:
    admin = WRITER.model_copy(update={"clearance": ClearanceLevel.RESTRICTED})
    setup.service.ingest_document(admin, request(), TRACE)
    for change in [
        {"asset_id": "other"},
        {"asset_id": "other", "binding_id": "other", "relative_file_name": "other.md"},
        {"asset_id": "other", "binding_id": "other", "document_id": "other"},
    ]:
        with pytest.raises(AuthorizationDeniedError):
            setup.service.ingest_document(admin, request(**change), "hijack_trace")
    with setup.uow() as u:
        a = u.data_assets.get_by_id("docasset")
        u.data_assets.upsert(
            a.model_copy(update={"classification": ClearanceLevel.RESTRICTED}),
            audit=audit("reclassified"),
        )
        u.commit()
    with pytest.raises(AuthorizationDeniedError):
        setup.service.ingest_document(WRITER, request(), TRACE)
    assert setup.runner.calls == 1


@pytest.mark.parametrize("path", ["../elsewhere", "prefix/../sales", "/abs", "hr/private"])
def test_untrusted_domain_directory_refused_before_write(setup: Setup, path: str) -> None:
    with setup.uow() as u:
        d = u.domains.get_by_id("sales")
        u.domains.upsert(
            d.model_copy(update={"knowledge_dir_relpath": path}), audit=audit("changed_dir")
        )
        u.commit()
    with pytest.raises(KnowledgeSyncError, match="INVALID_KNOWLEDGE_PATH"):
        setup.service.ingest_document(WRITER, request(), TRACE)
    assert not list(setup.root.iterdir()) and setup.runner.calls == 0


def test_sync_tree_rejects_unrelated_symlink(setup: Setup) -> None:
    (setup.root / "sales").mkdir()
    (setup.root / "sales/sibling").symlink_to(setup.root.parent)
    service = KnowledgeSyncService(
        setup.uow, setup.writer, SubprocessAtlasRagSyncRunner(setup.root)
    )
    with pytest.raises(KnowledgeSyncError, match="INVALID_KNOWLEDGE_PATH"):
        service.ingest_document(WRITER, request(), TRACE)
    assert not (setup.root / "sales/docs").exists() and setup.epoch() == 1


def test_default_wiring_executes_local_cli_fixture(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    script = setup.root.parent / "sync-fixture"
    script.write_text(
        f"#!{sys.executable}\n" + "import hashlib, json, pathlib, sys\n"
        "assert sys.argv[1:3] == ['sync', '--knowledge-dir']\n"
        "data = (pathlib.Path(sys.argv[3]) / 'docs/metric.md').read_bytes()\n"
        "print(json.dumps(dict(revision_id='local_r2', sync_id='local_sync', content_hash=hashlib.sha256(data).hexdigest())))\n"
    )
    script.chmod(0o700)
    monkeypatch.setenv("SHARED_KNOWLEDGE_ROOT", str(setup.root))
    monkeypatch.setenv("ATLASRAG_SYNC_EXECUTABLE", str(script))
    with TestClient(create_control_plane_app(AUTH, setup.uow)) as c:
        r = c.post(URL, headers=headers(c, domains=("sales",)), json=request().model_dump())
        assert r.status_code == 200, r.text
        receipt = r.json()["entity"]["sync_receipt"]
        assert (
            receipt["observed_revision_id"] == "local_r2"
            and receipt["observed_content_hash"] == DIGEST
        )
        assert str(setup.root.parent) not in r.text


@pytest.mark.parametrize("initial", [b"", b"old"])
def test_indeterminate_commit_keeps_recovery_evidence(setup: Setup, initial: bytes) -> None:
    dest = setup.root / ARGS["relative_path"]
    if initial:
        dest.parent.mkdir(parents=True)
        dest.write_bytes(initial)

    attempted = False

    class Uncertain(InMemoryControlPlaneUnitOfWork):
        def commit(self) -> None:
            nonlocal attempted
            attempted = True
            raise PersistenceError()

    def factory() -> InMemoryControlPlaneUnitOfWork:
        if attempted:
            raise PersistenceError()
        return Uncertain(setup.store)

    with pytest.raises(PersistenceError):
        KnowledgeSyncService(factory, setup.writer, setup.runner).ingest_document(
            WRITER, request(), TRACE
        )
    assert dest.read_text() == DOC
    (marker,) = dest.parent.glob(".ingest_undo_*")
    assert marker.read_bytes() == initial and marker.name.endswith(".absent") == (not initial)
    with pytest.raises(KnowledgeSyncError, match="KNOWLEDGE_WRITE_FAILED"):
        setup.service.ingest_document(WRITER, request(), "second_trace")
    assert setup.runner.calls == 1


def test_postgres_publication_uses_one_transaction(setup: Setup) -> None:
    from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
    from tests.unit.test_repositories_uow import FakeConnection

    result = setup.service.ingest_document(WRITER, request(), TRACE).entity
    with setup.uow() as u:
        audit_record = u.audit_traces.get_by_trace_id(TRACE)
        idem = u.audit_traces.get_idempotency_record(TRACE)
        assert idem
    conn = FakeConnection()
    conn.results.extend(
        [[], [{}], [], [result.asset.model_dump(mode="json")], [{}], [{"domain_epoch": 2}], [{}]]
    )
    with PostgresControlPlaneUnitOfWork(conn) as pg:
        pg.data_assets.publish_knowledge_document(
            result.asset, result.binding, audit=audit_record, idempotency=idem
        )
        assert int(conn.commits) == 0 and int(conn.rollbacks) == 0
        assert sum(q.startswith("UPDATE domains SET domain_epoch") for q, _ in conn.calls) == 1
        inserts = [q.split('"')[1] for q, _ in conn.calls if q.startswith("INSERT INTO")]
        assert inserts == ["data_assets", "asset_bindings", "audit_traces"]
        pg.commit()
    assert conn.commits == 1 and not conn.results


def test_replay_respects_clearance_of_historical_schema(setup: Setup) -> None:
    admin = WRITER.model_copy(update={"clearance": ClearanceLevel.RESTRICTED})
    first = setup.service.ingest_document(admin, request(), TRACE)
    asset = first.entity.asset
    with setup.uow() as u:
        sensitive = ColumnMaskingRule(
            column_name="restricted_field",
            data_type="text",
            classification=ClearanceLevel.RESTRICTED,
        )
        u.data_assets.upsert(
            asset.model_copy(update={"schema_columns": (sensitive,)}), audit=audit("add_column")
        )
        u.commit()
    second = setup.service.ingest_document(admin, request(), "trace_schema_version")
    assert second.entity.asset.schema_columns == (sensitive,)
    with setup.uow() as u:
        u.data_assets.upsert(asset, audit=audit("remove_column"))
        u.commit()
    with pytest.raises(AuthorizationDeniedError):
        setup.service.ingest_document(WRITER, request(), "trace_schema_version")
    assert setup.runner.calls == 2


def test_sync_child_receives_only_operator_environment(
    setup: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    secret_names = (
        "ATLAS_JWT_SECRET",
        "CONTROL_PLANE_POSTGRES_DSN",
        "WAREHOUSE_WRITER_POSTGRES_DSN",
    )
    for name in secret_names:
        monkeypatch.setenv(name, "test-sentinel")
    script = setup.root.parent / "env-check"
    script.write_text(
        f"#!{sys.executable}\nimport os, sys\n"
        f"if any(k in os.environ for k in {secret_names!r}): sys.exit(1)\n"
        + "print("
        + repr(json.dumps(dict(revision_id="rev", sync_id="sync", content_hash=DIGEST)))
        + ")\n"
    )
    script.chmod(0o700)
    result = KnowledgeSyncService(
        setup.uow, setup.writer, SubprocessAtlasRagSyncRunner(setup.root, str(script))
    ).ingest_document(WRITER, request(), TRACE)
    assert result.entity.sync_receipt.status == "SUCCEEDED"


def test_sync_stdout_has_kernel_enforced_limit(setup: Setup) -> None:
    (setup.root / "sales").mkdir()

    def capped(argv: list[str], **kw: Any) -> subprocess.CompletedProcess[bytes]:
        fd = kw["stdout"].fileno()
        assert os.write(fd, bytes(65537)) == 65537
        with pytest.raises(PermissionError):
            os.write(fd, b"x")
        assert os.fstat(fd).st_size == 65537
        return subprocess.CompletedProcess(argv, 0)

    with pytest.raises(KnowledgeSyncError, match="^ATLASRAG_SYNC_FAILED$"):
        SubprocessAtlasRagSyncRunner(setup.root, runner=capped).run_sync(**ARGS)


def test_reassigned_directory_cannot_sync_foreign_bound_files(setup: Setup) -> None:
    setup.service.ingest_document(WRITER, request(), TRACE)
    with setup.uow() as u:
        for slug, path in (("sales", "sales_new"), ("hr", "sales")):
            u.domains.upsert(
                u.domains.get_by_id(slug).model_copy(update={"knowledge_dir_relpath": path}),
                audit=audit("move_path_" + slug),
            )
        u.commit()
    writer = WRITER.model_copy(update={"authorized_domains": ("hr",)})
    with pytest.raises(AuthorizationDeniedError):
        setup.service.ingest_document(
            writer,
            request(
                domain_id="hr",
                asset_id="another",
                binding_id="another",
                relative_file_name="sibling.md",
            ),
            "foreign_scan",
        )
    assert setup.runner.calls == 1
    assert not (setup.root / "sales/sibling.md").exists()
    assert (setup.root / ARGS["relative_path"]).read_text() == DOC


def test_rebinding_cannot_orphan_published_file(setup: Setup) -> None:
    setup.service.ingest_document(WRITER, request(), TRACE)
    with pytest.raises(AuthorizationDeniedError):
        setup.service.ingest_document(
            WRITER, request(relative_file_name="replacement.md"), "orphan_trace"
        )
    assert setup.epoch() == 2 and setup.runner.calls == 1


@pytest.mark.parametrize("existing", [True, False])
def test_sibling_commit_marker_prevents_whole_directory_sync(setup: Setup, existing: bool) -> None:
    dest = setup.root / ARGS["relative_path"]
    dest.parent.mkdir(parents=True)
    marker = ".ingest_undo_" + hashlib.sha256(b"other.md").hexdigest()
    if not existing:
        marker += ".absent"
    (dest.parent / marker).write_bytes(b"prior" if existing else b"")
    (dest.parent / "other.md").write_text("pending")

    def unexpected(*args: Any, **kw: Any) -> subprocess.CompletedProcess[bytes]:
        pytest.fail("CLI started while a sibling commit was unresolved")

    with pytest.raises(KnowledgeSyncError, match="^KNOWLEDGE_WRITE_FAILED$"):
        KnowledgeSyncService(
            setup.uow, setup.writer, SubprocessAtlasRagSyncRunner(setup.root, runner=unexpected)
        ).ingest_document(WRITER, request(), TRACE)
    assert not dest.exists() and setup.epoch() == 1


@pytest.mark.parametrize("mode", ["unauthenticated", "forbidden", "declared", "chunked"])
async def test_ingest_checks_authority_and_wire_budget_before_parsing(
    setup: Setup, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    from services.control_plane.api import v1

    monkeypatch.setattr(v1, "_INGEST_WIRE_LIMIT", 64)
    app = create_control_plane_app(
        AUTH, setup.uow, knowledge_writer=setup.writer, atlasrag_sync_runner=setup.runner
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as c:
        h = {"content-type": "application/json"}
        if mode != "unauthenticated":
            token = await c.post(
                "/api/auth/demo-token",
                json={
                    "roles": ["analyst" if mode == "forbidden" else "admin"],
                    "authorized_domains": ["sales"],
                },
            )
            h["authorization"] = "Bearer " + token.json()["access_token"]
        if mode == "declared":
            h["content-length"] = "65"

        async def chunks() -> AsyncIterator[bytes]:
            assert mode == "chunked", "request body was consumed before admission"
            yield b" " * 32
            yield b" " * 33
            pytest.fail("consumer read beyond the wire limit")

        r = await c.post(URL, headers=h, content=chunks())
        assert r.status_code == {"unauthenticated": 401, "forbidden": 403}.get(mode, 413)
        assert setup.runner.calls == 0 and setup.epoch() == 1


def test_new_document_has_durable_absence_marker_before_sync(setup: Setup) -> None:
    dest = setup.root / ARGS["relative_path"]
    with setup.writer.serialized() as fs:
        with fs.stage_write(ARGS["relative_path"], DOC.encode()) as stage:
            assert dest.read_text() == DOC
            (marker,) = dest.parent.glob(".ingest_undo_*.absent")
            assert marker.read_bytes() == b""
            stage.accepted = True
    assert not marker.exists() and dest.read_text() == DOC
