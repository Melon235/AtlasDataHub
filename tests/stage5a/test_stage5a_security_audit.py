"""Offline release, audit, resource ownership and shared-directory invariants."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from threading import Event
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from services.assistant.llm_adapter import (
    IntranetOpenAiCompatibleConfig,
    IntranetOpenAiCompatibleSynthesizer,
    IntranetSynthesisError,
)
from services.assistant.planner import candidate_table
from services.assistant.service import AssistantOrchestrationService
from services.assistant.state import AssistantExecutionOutput, AssistantQueryRequest
from services.control_plane.repositories.errors import EntityConflictError, MissingDomainEpochError
from services.control_plane.repositories.memory import (
    InMemoryControlPlaneStore,
    InMemoryControlPlaneUnitOfWork,
)
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    CompiledSqlDecision,
    RetryClass,
    SearchDomainDocsResponse,
    SqlDecisionOutcome,
)
from services.control_plane.seed import (
    DEMO_PERSONAS,
    DemoWarehouseDataset,
    materialize_demo_knowledge_dir,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.knowledge_sync_service import KnowledgeSyncError
from services.data_mcp.executor import CancelHandle, WarehouseQueryResult
from services.data_mcp.policy_compiler import PolicyCompiler
from services.knowledge_sync.bridge import stage13_document_id
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator, DualMcpFanOutResult
from tests.unit.test_dual_mcp_clients import rag_payload
from tests.unit.test_knowledge_sync_and_stage4_e2e import Setup, request
from tests.unit.test_policy_compiler import snapshot
from tests.unit.test_repositories_uow import FakeConnection, domain


@pytest.fixture
def factory() -> Callable[[], InMemoryControlPlaneUnitOfWork]:
    store = InMemoryControlPlaneStore()

    def create() -> InMemoryControlPlaneUnitOfWork:
        return InMemoryControlPlaneUnitOfWork(store)

    with create() as u:
        u.domains.create(domain())
        u.commit()
    return create


def rag(trace: str) -> SearchDomainDocsResponse:
    return SearchDomainDocsResponse.model_validate(rag_payload() | {"trace_id": trace})


async def test_revoke_before_intranet_disclosure(
    factory: Callable[[], InMemoryControlPlaneUnitOfWork],
) -> None:
    trace = "before_intranet"

    def finish() -> DualMcpFanOutResult:
        with factory() as u:
            u.domains.bump_domain_epoch("sales")
            u.commit()
        return DualMcpFanOutResult(
            trace_id=trace,
            mcp_session_id="mcp_" + trace,
            overall_status="OK",
            retry_budget=0,
            rag_response=rag(trace),
        )

    fan = Mock(spec=DualMcpFanOutCoordinator)
    fan.execute = AsyncMock(side_effect=lambda *a, **kw: finish())
    synth = Mock(mode="intranet", synthesize=AsyncMock(return_value="ok"))
    svc = AssistantOrchestrationService(fan, Mock(spec=DataMcpClient), factory, synth)
    result = await svc.query(DEMO_PERSONAS["alice"], AssistantQueryRequest(question="制度"), trace)
    synth.synthesize.assert_not_awaited()
    assert result.status == "DENIED" and not result.rag_evidence
    with factory() as u:
        assert u.audit_traces.get_by_trace_id(trace).status_code == "DENIED"


def test_publication_locks_only_live_epoch_rows_until_commit() -> None:
    conn = FakeConnection()
    with PostgresControlPlaneUnitOfWork(conn) as u:
        conn.results.append([{"domain_id": "sales", "domain_epoch": 4}])
        assert u.domains.active_epochs_for_publication(("sales",)) == {"sales": 4}
        stmt, params = conn.calls[-1]
        assert "is_active ORDER BY domain_id FOR SHARE" in stmt and params == (["sales"],)
        assert conn.commits == 0
        u.commit()
    with PostgresControlPlaneUnitOfWork(conn) as u:
        conn.results.append([])
        with pytest.raises(MissingDomainEpochError):
            u.domains.active_epochs_for_publication(("sales",))


async def test_sql_decision_required_before_sibling_release_and_collision_audited(
    factory: Callable[[], InMemoryControlPlaneUnitOfWork],
) -> None:
    trace = "required_decision"
    fan = Mock(spec=DualMcpFanOutCoordinator)
    fan.execute = AsyncMock(
        return_value=DualMcpFanOutResult(
            trace_id=trace,
            mcp_session_id="mcp_" + trace,
            overall_status="PARTIAL_OK",
            retry_budget=0,
            rag_response=rag(trace),
            data_error_reason="PERSISTENCE_FAILURE",
        )
    )
    svc = AssistantOrchestrationService(fan, Mock(spec=DataMcpClient), factory)
    req = AssistantQueryRequest(question="本地政策", sql_override="SELECT count(*) FROM orders")
    first = await svc.query(DEMO_PERSONAS["alice"], req, trace)
    assert first.status == "SECURITY_BLOCKED" and first.retry_budget == 0
    assert not first.rag_evidence and not first.sql_panel
    with factory() as u:
        original = u.audit_traces.get_by_trace_id(trace)
    with pytest.raises(EntityConflictError):
        await svc.query(DEMO_PERSONAS["alice"], req, trace)
    assert len({call.kwargs["sql_trace_id"] for call in fan.execute.await_args_list}) == 2
    with factory() as u:
        assert u.audit_traces.get_by_trace_id(trace) == original
        assert [r.status_code for r in u.audit_traces.list_recent("alice")] == [
            "SECURITY_BLOCKED"
        ] * 2


@pytest.mark.parametrize("trigger", [True, False])
def test_ingest_matches_live_manifest_before_install(tmp_path: Path, trigger: bool) -> None:
    materialize_demo_knowledge_dir(tmp_path)
    setup = Setup(tmp_path)
    path = "sales/revenue_policy.md"
    before = (tmp_path / path).read_bytes()
    with pytest.raises(AuthorizationDeniedError):
        setup.service.ingest_document(
            DEMO_PERSONAS["admin"],
            request(
                relative_file_name="revenue_policy.md",
                document_id=stage13_document_id(path),
                classification=ClearanceLevel.RESTRICTED,
                trigger_sync=trigger,
            ),
            "manifest_ingest",
        )
    assert (tmp_path / path).read_bytes() == before
    assert setup.runner.calls == 0 and setup.epoch() == 1


def test_seed_preserves_existing_shared_tree(tmp_path: Path) -> None:
    shared = tmp_path / "shared"
    shared.mkdir()
    sentinel = tmp_path / "existing"
    sentinel.write_text("preserve")
    (shared / ".atlasrag-mcp.json").hardlink_to(sentinel)
    with pytest.raises(FileExistsError):
        materialize_demo_knowledge_dir(shared)
    assert sentinel.read_text() == "preserve"
    alias = tmp_path / "alias"
    alias.symlink_to(shared, target_is_directory=True)
    with pytest.raises(KnowledgeSyncError):
        materialize_demo_knowledge_dir(alias / "child")
    assert not (shared / "child").exists()


def synth_with(transport: httpx.AsyncBaseTransport) -> IntranetOpenAiCompatibleSynthesizer:
    return IntranetOpenAiCompatibleSynthesizer(
        IntranetOpenAiCompatibleConfig(enabled=True, endpoint_url="http://localhost"),
        transport=transport,
    )


@pytest.mark.parametrize(
    "inner",
    [
        '{"web_invoked":true,"web_invoked":false,"answer_markdown":"summary"}',
        '{"web_invoked":false,"answer_markdown":"summary","score":NaN}',
        json.dumps({"web_invoked": False, "answer_markdown": "引用 &#76;9"}),
    ],
)
async def test_llm_provenance_rejects_ambiguous_content(inner: str) -> None:
    synth = synth_with(
        httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                json={"choices": [{"message": {"content": inner}}]},
            )
        )
    )
    with pytest.raises(IntranetSynthesisError):
        await synth.synthesize(AssistantExecutionOutput(status="OK"))


async def test_llm_cancel_waits_for_stream_close() -> None:
    entered, closing, release, closed = (asyncio.Event() for _ in range(4))

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            entered.set()
            await asyncio.Event().wait()
            yield b""

        async def aclose(self) -> None:
            closing.set()
            await release.wait()
            closed.set()

    synth = synth_with(httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream())))
    task = asyncio.create_task(synth.synthesize(AssistantExecutionOutput(status="OK")))
    async with asyncio.timeout(2):
        await entered.wait()
        task.cancel()
        await closing.wait()
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set()


async def test_demo_worker_settles_before_cancel_returns() -> None:
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    interrupted, closed = Event(), Event()

    class Worker(DemoWarehouseDataset):
        def _read(
            self, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
        ) -> WarehouseQueryResult:
            unregister = cancel_handle.register(interrupted.set)
            try:
                loop.call_soon_threadsafe(entered.set)
                assert interrupted.wait(2)
                cancel_handle.check()
                pytest.fail("expected cancellation")
            finally:
                unregister()
                closed.set()

    decision = PolicyCompiler().compile("SELECT id FROM orders", snapshot())
    task = asyncio.create_task(
        Worker().execute(decision=decision, max_payload_bytes=512, cancel_handle=CancelHandle())
    )
    async with asyncio.timeout(2):
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert closed.is_set()


def test_candidate_table_handles_optional_terminator(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.assistant import planner

    grammar = Mock(wraps=planner._SIMPLE_QUERY)
    monkeypatch.setattr(planner, "_SIMPLE_QUERY", grammar)
    assert candidate_table("SELECT amount FROM orders   ;  ") == "orders"
    grammar.fullmatch.assert_called_once_with("SELECT amount FROM orders")
    assert candidate_table("SELECT amount FROM orders   ORDER BY amount") is None


@pytest.mark.parametrize(
    "host",
    [
        "[::ffff:192.0.2.1]",
        "[::ffff:169.254.169.254]",
        "[::ffff:10.0.0.1]",
        "0.0.0.0",
        "[::]",
        "[ff02::1]",
    ],
)
def test_non_admitted_address_ranges(host: str) -> None:
    with pytest.raises(ValueError):
        IntranetOpenAiCompatibleConfig(enabled=True, endpoint_url=f"http://{host}")


async def test_cancelled_assistant_settles_audit(
    factory: Callable[[], InMemoryControlPlaneUnitOfWork],
) -> None:
    entered, closed = asyncio.Event(), asyncio.Event()

    async def pending(*args: object, **kwargs: object) -> None:
        try:
            entered.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    fan = Mock(spec=DualMcpFanOutCoordinator)
    fan.execute = AsyncMock(side_effect=pending)
    svc = AssistantOrchestrationService(fan, Mock(spec=DataMcpClient), factory)
    trace = "cancelled_assistant"
    task = asyncio.create_task(
        svc.query(DEMO_PERSONAS["alice"], AssistantQueryRequest(question="制度"), trace)
    )
    async with asyncio.timeout(3):
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert closed.is_set()
    with factory() as u:
        record = u.audit_traces.get_by_trace_id(trace)
        assert record.status_code == "CANCELLED" and not record.local_citation_ids


def test_loopback_literals_stay_local() -> None:
    base = IntranetOpenAiCompatibleConfig(
        enabled=True, endpoint_url="http://LOCALHOST", allowed_hosts=("localhost",)
    )
    assert base.endpoint_url == "http://127.0.0.1"
    mapped = IntranetOpenAiCompatibleConfig(enabled=True, endpoint_url="http://[::ffff:127.0.0.1]")
    assert mapped.endpoint_url and httpx.URL(mapped.endpoint_url).host in (
        "::ffff:127.0.0.1",
        "::ffff:7f00:1",
    )


@pytest.mark.parametrize("schema", ["staging_derived", "raw_restricted"])
def test_protected_schema_never_receives_syntax_repair_budget(
    schema: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlglot.errors import ParseError

    # Exercise the parser-failure boundary without sending any query to a warehouse.
    parser = Mock(side_effect=ParseError("test parser unavailable"))
    monkeypatch.setattr("services.data_mcp.policy_compiler.sqlglot.parse", parser)
    decision = PolicyCompiler().compile(f"SELECT id FROM {schema}.sample", snapshot())
    assert decision.outcome == SqlDecisionOutcome.TERMINAL_BLOCK
    assert decision.retry_class == RetryClass.TERMINAL_BLOCK
    assert decision.compiled_sql is None
