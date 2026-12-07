"""Offline regressions for measurement boundaries and private test diagnostics."""

import os
import subprocess
import sys
from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from types import NoneType, UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin, get_type_hints
from unittest.mock import AsyncMock, Mock, patch

import httpx
import pytest
from pydantic import AwareDatetime, BaseModel, ValidationError

from benchmarks.observations import GateFailure, check_canaries, check_response
from benchmarks.run_all import write_report
from benchmarks.workloads import EAST, TERMINAL_CASES, Suite, check_terminal
from services.assistant.state import AssistantExecutionOutput, AssistantQueryResponse
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.memory import _Session, _State
from services.control_plane.schemas.contracts import Principal
from services.data_mcp.catalog import read_policy_context
from services.data_mcp.policy_compiler import PolicyCompiler
from services.workbench.accounts import ACCOUNTS
from services.workbench.runtime import WorkbenchRuntime
from tests.unit.test_repositories_uow import domain

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    "value",
    [
        {b"cnry_sales_west_7f3a": 1},
        (frozenset({"CnRy_RAW_PII_1F4A"}),),
        bytearray(b"cnry_sales_west_7f3a"),
        memoryview(b"cnry_sales_west_7f3a"),
    ],
)
def test_scanner_checks_case_bytes_sets_and_keys(value: object) -> None:
    with pytest.raises(GateFailure, match="CANARY_SCOPE_VIOLATION"):
        check_canaries(EAST, value)
    check_canaries(EAST, {"cnry_sales_east_2c9b", b"CnRy_SALES_SHARED_C32D"})


@pytest.mark.parametrize("location", ["header", "text", "json", "sse"])
def test_wire_before_status_and_decoding(location: str) -> None:
    headers = {"content-type": "text/plain"}
    body = b""
    if location == "header":
        headers["x-error"] = "cnry_sales_west_7f3a"
    elif location == "text":
        body = b"invalid json cnry_sales_west_7f3a"
    elif location == "json":
        headers["content-type"] = "application/json"
        body = rb'{"msg":"\u0063nry_sales_west_7f3a"}'
    else:
        headers["content-type"] = "text/event-stream"
        body = b'data: {"extra":\ndata: ' + rb'"\u0063nry_sales_west_7f3a"}' + b"\n\n"
    with pytest.raises(GateFailure, match="CANARY_SCOPE_VIOLATION"):
        check_response(EAST, httpx.Response(403, headers=headers, content=body))


@pytest.mark.parametrize("leak", [False, True])
async def test_authenticated_denial_cohorts(leak: bool) -> None:
    paths = []

    async def handle(r: httpx.Request) -> httpx.Response:
        paths.append((r.url.path, r.headers["authorization"]))
        authenticated = r.headers["authorization"] == "Bearer east-fixture"
        body = dict(
            status="DENIED",
            reason_code="AUTHORIZATION_DENIED" if authenticated else "UNAUTHENTICATED",
        )
        if authenticated and leak:
            body["payload"] = "private"
        return httpx.Response(403 if authenticated else 401, json=body)

    async def only_negative(n: int, op: Callable[[int], Awaitable[None]]) -> dict[str, int]:
        for i in range(5, n, 6):
            await op(i)
        return {"n": n}

    async with httpx.AsyncClient(
        base_url="http://localhost", transport=httpx.MockTransport(handle)
    ) as http:
        suite = Suite(Mock(), http, Mock(), Mock(), False, {})
        suite.headers[EAST] = {"Authorization": "Bearer east-fixture"}
        with patch("benchmarks.workloads.wave", only_negative):
            if leak:
                with pytest.raises(GateFailure, match="DENIED_PAYLOAD"):
                    await suite.mixed()
            else:
                counts = (await suite.mixed())["denial_counts"]
                assert counts == dict(
                    unauthenticated=4, foreign_scope=4, foreign_lineage=4, admin_portal=4
                )
                assert len({p for p, token in paths if token == "Bearer east-fixture"}) == 3


def test_terminal_matrix_and_sealed_publication(tmp_path: Path) -> None:
    runtime = WorkbenchRuntime(tmp_path / "kb", hash_salt="test-only-salt")
    try:
        _, domains, clearance, roles = ACCOUNTS[EAST]
        p = Principal(
            principal_id=EAST,
            subject=EAST,
            authorized_domains=domains,
            clearance=clearance,
            roles=roles,
        )
        ctx = read_policy_context(runtime.uow, p, "offline_fence", domains)
        decisions = [PolicyCompiler.compile(q, ctx) for _, q in TERMINAL_CASES]
        assert all(d.outcome == "TERMINAL_BLOCK" and d.compiled_sql is None for d in decisions)
        assert len({d.violated_rule_id for d in decisions}) >= 3
    finally:
        runtime.warehouse.close()
    body = AssistantQueryResponse(
        **AssistantExecutionOutput(status="TERMINAL_BLOCK").sealed().model_dump(),
        trace_id="offline_fence",
        mcp_session_id="mcp_offline_fence",
        attempts=1,
        retry_budget=0,
        graph_trace=("emit_terminal_block",),
        answer_markdown="安全策略已终止查询。",
        synthesizer_mode="local",
    ).model_dump(mode="json")
    check_terminal(body)
    with pytest.raises(GateFailure):
        check_terminal({**body, "answer_markdown": "unexpected business value"})
    with pytest.raises(ValidationError):
        check_terminal({**body, "sql_panel": {**body["sql_panel"], "compiled_sql": "private"}})


def test_shared_snapshot_leaves_and_savepoint() -> None:
    def immutable(t: Any) -> None:
        origin = get_origin(t)
        if origin is Annotated:
            immutable(get_args(t)[0])
        elif origin is Literal:
            for literal in get_args(t):
                immutable(type(literal))
        elif origin in (tuple, UnionType, Union):
            for arg in get_args(t):
                if arg is not Ellipsis:
                    immutable(arg)
        elif isinstance(t, type) and issubclass(t, BaseModel):
            assert t.model_config.get("frozen")
            for field in t.model_fields.values():
                immutable(field.annotation)
        else:
            assert isinstance(t, type) and issubclass(
                t, (str, int, float, datetime, AwareDatetime, NoneType)
            ), t

    for field, annotation in get_type_hints(_State).items():
        if field != "idempotency":
            immutable(get_args(annotation)[1])
    key = "audit_fixture"
    receipt = IdempotencyRecord(
        trace_id=key,
        principal_id=EAST,
        action="shadow_table_swap",
        request_fingerprint="0" * 64,
        response_entity={"items": [{"version": 1}]},
    )
    published = _State(domains={"sales": domain()}, idempotency={key: receipt})
    tx = _Session(published.fork())
    with pytest.raises(ValueError), tx.savepoint():
        tx.state.idempotency[key].response_entity["items"][0]["version"] = 2
        tx.state.domains.clear()
        raise ValueError
    assert tx.state == published and receipt.response_entity == {"items": [{"version": 1}]}


async def test_remote_failure_text_cannot_be_published(tmp_path: Path) -> None:
    data = Mock()
    data.execute_governed_sql = AsyncMock(
        return_value=Mock(
            model_dump=lambda **kw: {"status": "ERROR", "reason_code": "SyntheticPrivateValue"}
        )
    )
    suite = Suite(Mock(), Mock(), data, Mock(), False, {})
    suite.people[EAST] = Mock()
    with pytest.raises(GateFailure, match="^DATA_QUERY_FAILED$"):
        await suite.sql(EAST)
    with (
        patch.object(Path, "replace", side_effect=OSError("publication failed")),
        pytest.raises(OSError),
    ):
        write_report(
            tmp_path, dict(timestamp_utc="fixture", profile="quick", status="FAIL", groups={})
        )
    assert not list(tmp_path.iterdir())


def test_native_failure_artifacts_hide_connection_parameters(tmp_path: Path) -> None:
    secret = "SyntheticCredentialForTest"
    sample = tmp_path / "test_native_fixture.py"
    sample.write_text(
        "import pytest\n@pytest.fixture\ndef connection():\n"
        f"    return 'postgresql://user:{secret}@localhost/db'\n"
        "def test_failure(connection):\n    print(connection)\n    raise RuntimeError(connection)\n"
    )
    junit = tmp_path / "junit.xml"
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "--showlocals",
            "-p",
            "tests.integration.conftest",
            "-o",
            "junit_logging=all",
            "--junitxml",
            str(junit),
            str(sample),
        ],
        cwd=ROOT,
        env={**os.environ, "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "PYTEST_PLUGINS": ""},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert run.returncode == 1 and "RuntimeError" in run.stdout
    assert all(secret not in item for item in (run.stdout, run.stderr, junit.read_text()))


async def test_cancellation_claim_requires_settled_sibling() -> None:
    async def witness_only(_n: int, run: Callable[[int], Awaitable[None]]) -> dict[str, int]:
        await run(0)
        return {"n": 1}

    async def claimed(_name: str, _path: str, *, body: object, trace: str) -> dict[str, object]:
        return {"trace_id": trace, "sibling_cancelled": True}

    suite = Suite(Mock(), Mock(), Mock(), Mock(), True, {})
    with (
        patch.object(suite, "request", claimed),
        patch("benchmarks.workloads.wave", witness_only),
        pytest.raises(GateFailure, match="CANCELLATION_WITNESS"),
    ):
        await suite.terminal()
