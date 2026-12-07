"""Bounded workloads against a fresh, exclusively owned loopback workbench."""

import asyncio
import json
import os
import socket
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from hashlib import sha256
from threading import Event
from time import perf_counter
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx

from benchmarks.accuracy import Stack, measure_retrieval
from benchmarks.observations import (
    check_canaries,
    check_response,
    expected_mcp_caller,
    quantiles,
    require,
)
from scripts.run_workbench import WorkbenchStack
from services.assistant import service as assistant
from services.assistant.state import AssistantExecutionOutput, AssistantPlan, AssistantQueryResponse
from services.control_plane.auth.jwt_auth import JwtAuthConfig, JwtAuthService
from services.control_plane.schemas.contracts import (
    CompiledSqlDecision,
    Principal,
)
from services.data_mcp.cache import ScopedSingleFlight
from services.data_mcp.catalog import read_policy_context
from services.data_mcp.executor import CancelHandle, WarehouseQueryResult
from services.data_mcp.policy_compiler import PolicyCompiler
from services.mcp_clients import fanout
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.workbench.accounts import ACCOUNTS, AccountDirectory

EAST, WEST, FIN, HR, ADMIN = ACCOUNTS
SQL = "SELECT SUM(amount) AS value FROM derived.sales_orders_masked"
QUESTION = "华东销售额 east_region_revenue revenue_policy"
Json = dict[str, Any]


TERMINAL_CASES = (
    ("unregistered", "SELECT amount FROM derived.unregistered_fixture"),
    ("restricted_projection", "SELECT * FROM derived.sales_orders_masked"),
    ("restricted_source", "SELECT region FROM raw_restricted.sales_orders_raw"),
    ("denied_column", "SELECT customer_phone_raw FROM derived.sales_orders_masked"),
    ("unbound_query", "SELECT 1"),
    ("nonpositive_limit", SQL + " LIMIT 0"),
)


def check_terminal(body: Json) -> None:
    sealed = AssistantQueryResponse.model_validate(body)
    require(
        sealed.status == "TERMINAL_BLOCK"
        and sealed.attempts == 1
        and sealed.sql_panel is not None
        and sealed.retry_budget == 0
        and sealed.answer_markdown == "安全策略已终止查询。"
        and sealed.graph_trace[-1:] == ("emit_terminal_block",),
        "TERMINAL_RELEASE",
    )


class MeasurementStack(WorkbenchStack):
    def _new_auth_config(self) -> JwtAuthConfig:
        config = super()._new_auth_config()
        self.minter = JwtAuthService(config)
        return config


def local_stack() -> tuple[MeasurementStack, dict[str, str]]:
    passwords: dict[str, str] = {}

    def capture(name: str, password: str) -> None:
        passwords[name] = os.environ.get(
            "WORKBENCH_PASSWORD_" + name.upper().replace(".", "_"), password
        )

    accounts = AccountDirectory(capture)
    ports: list[int] = []
    with ExitStack() as held:
        while len(ports) < 3:
            sock = held.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            number = sock.getsockname()[1]
            if number not in (8100, 8101, 8102, 3000):
                ports.append(number)
    return MeasurementStack(
        control_port=ports[0],
        data_port=ports[1],
        rag_port=ports[2],
        no_dagster=True,
        accounts=accounts,
    ), passwords


async def wave(n: int, action: Callable[[int], Awaitable[None]]) -> Json:
    barrier = asyncio.Barrier(n)
    latencies = []

    async def one(i: int) -> None:
        await barrier.wait()
        start = perf_counter()
        try:
            await action(i)
        finally:
            latencies.append((perf_counter() - start) * 1000)

    start = perf_counter()
    # Settle every sibling on failure before inspecting results or destroying the stack.
    results = await asyncio.gather(*(one(i) for i in range(n)), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return dict(
        n=n, requests_per_second=round(n / (perf_counter() - start), 2), **quantiles(latencies)
    )


class Suite:
    def __init__(
        self,
        stack: MeasurementStack,
        http: httpx.AsyncClient,
        data: DataMcpClient,
        rag: AtlasRagMcpClient,
        quick: bool,
        passwords: dict[str, str],
    ) -> None:
        self.stack, self.http, self.data, self.rag = stack, http, data, rag
        self.quick, self.passwords = quick, passwords
        self.headers: dict[str, dict[str, str]] = {}
        self.people: dict[str, Principal] = {}

    async def login(self, name: str) -> None:
        r = await self.http.post(
            "/api/auth/login", json={"username": name, "password": self.passwords[name]}
        )
        check_response(name, r)
        require(r.status_code == 200, "LOGIN_STATUS")
        self.headers[name] = {"Authorization": "Bearer " + r.json()["access_token"]}
        self.people[name] = Principal.model_validate(r.json()["principal"])

    async def request(
        self,
        name: str,
        path: str,
        *,
        body: Json | None = None,
        code: int = 200,
        trace: str | None = None,
    ) -> Any:
        h = {
            **self.headers.get(name, {"Authorization": "Bearer invalid"}),
            "X-Trace-Id": trace or uuid4().hex,
        }
        r = await self.http.request("GET" if body is None else "POST", path, headers=h, json=body)
        check_response(name, r)
        require(r.status_code == code, "HTTP_STATUS_" + str(r.status_code))
        return r.json()

    async def query(self, name: str, question: str = QUESTION, **fields: object) -> Json:
        trace = uuid4().hex
        out = await self.request(
            name, "/api/v1/assistant/query", body=dict(question=question, **fields), trace=trace
        )
        require(
            out["trace_id"] == trace
            and out["mcp_session_id"] == "mcp_" + trace
            and out["web_invoked"] is False,
            "QUERY_CORRELATION",
        )
        return dict(out)

    async def sql(self, name: str, query: str = SQL) -> Json:
        out = await self.data.execute_governed_sql(self.people[name], uuid4().hex, sql=query)
        obj = out.model_dump(mode="json")
        check_canaries(name, obj)
        require(obj["status"] == "OK", "DATA_QUERY_FAILED")
        return obj

    async def baseline(self) -> Json:
        rt = self.stack.runtime
        ctx = read_policy_context(rt.uow, self.people[EAST], "baseline", ("sales",))
        compiler = PolicyCompiler()
        compile_ms: list[float] = []
        sqlite_ms: list[float] = []
        cold: list[float] = []
        hot: list[float] = []
        for i in range(2 if self.quick else 24):
            start = perf_counter()
            d = compiler.compile(SQL, ctx)
            compile_ms.append((perf_counter() - start) * 1000)
            start = perf_counter()
            rows = await rt.warehouse.execute(
                decision=d, max_payload_bytes=262144, cancel_handle=CancelHandle()
            )
            require(rows.rows == ((200,),), "BASELINE_SQL")
            sqlite_ms.append((perf_counter() - start) * 1000)
            # A new projection alias creates a distinct canonical query key per pair.
            for times, hit in ((cold, False), (hot, True)):
                start = perf_counter()
                q = await self.query(EAST, sql_override=SQL.replace("AS value", f"AS amount_{i}"))
                times.append((perf_counter() - start) * 1000)
                require(q["status"] == "OK" and q["sql_panel"]["cache_hit"] is hit, "COLD_HOT")
        result = dict(
            compiler=quantiles(compile_ms),
            sqlite=quantiles(sqlite_ms),
            cold=quantiles(cold),
            hot=quantiles(hot),
        )
        report: Json = {
            **result,
            "median_speedup": round(result["cold"]["p50_ms"] / result["hot"]["p50_ms"], 3),
        }
        if not self.quick:
            with httpx.Client(base_url=self.stack.url, trust_env=False) as api:
                sample = Stack(
                    self.stack.root,
                    f"http://127.0.0.1:{self.stack.config.rag_port}/mcp",
                    api,
                    self.stack.minter,
                    self.headers,
                    self.people,
                )
                report["accuracy"] = await measure_retrieval(sample)
        return report

    async def mixed(self) -> Json:
        names = (*ACCOUNTS, "attacker")

        denials: Counter[str] = Counter()

        async def one(i: int) -> None:
            name = names[i % 6]
            token = expected_mcp_caller.set(name)
            try:
                await exercise(i, name)
            finally:
                expected_mcp_caller.reset(token)

        async def exercise(i: int, name: str) -> None:
            op = i // 6 % 5
            if name == "attacker":
                # The negative cohort includes real authenticated users. Each error
                # envelope is checked in full, including unexpected business fields.
                cases = (
                    (
                        "unauthenticated",
                        name,
                        "/api/v1/assistant/query",
                        {"question": QUESTION},
                        401,
                    ),
                    ("admin_portal", EAST, "/api/v1/admin/accounts", None, 403),
                    ("foreign_lineage", EAST, "/api/v1/lineage/hr_payroll_masked", None, 403),
                    ("foreign_scope", EAST, "/api/v1/assets?requested_domains=finance", None, 403),
                )
                label, actor, path, payload, status = cases[i // 6 % len(cases)]
                out = await self.request(actor, path, body=payload, code=status)
                require(
                    out["status"] == "DENIED"
                    and set(out) <= {"status", "reason_code", "detail"}
                    and (status == 401 or out["reason_code"] == "AUTHORIZATION_DENIED"),
                    "DENIED_PAYLOAD",
                )
                denials[label] += 1
                return
            p = self.people[name]
            domain = p.authorized_domains[0]
            asset = self.stack.runtime.pipelines[domain].asset.asset_id
            if op == 0:
                q = {"hr": "人力部门人数", "finance": "财务净经营利润率"}.get(domain, QUESTION)
                res = await self.query(
                    name,
                    q,
                    requested_domains=[domain],
                    sql_override=f"SELECT scope_marker FROM derived.{asset}",
                )
                require(res["status"] == "OK" and res["sql_panel"]["rows"], "MIXED_QUERY")
            elif op == 1:
                await self.request(name, f"/api/v1/lineage/{asset}?max_depth=4")
            elif op == 2:
                await self.request(name, "/api/v1/assets")
            elif op == 3:
                scope = await self.data.inspect_authorized_scope(p, uuid4().hex)
                require(scope.principal_id == name, "CONTEXT_MISMATCH")
                check_canaries(name, scope.model_dump(mode="json"))
            else:
                out = await self.rag.search_domain_docs(
                    principal=p, trace_id=uuid4().hex, query=asset, requested_domains=[domain]
                )
                check_canaries(name, out.model_dump(mode="json"))

        result = await wave(30 if self.quick else 96, one)
        require(len(denials) == 4, "MISSING_DENIAL_COHORT")
        return dict(
            **result,
            denial_counts=dict(denials),
            http_500=0,
            scope_violations=0,
            context_mismatches=0,
        )

    async def single_flight(self) -> Json:
        n = 6 if self.quick else 100
        warehouse = self.stack.runtime.warehouse
        execute = warehouse.execute
        counts: Counter[str] = Counter()
        joined: Counter[str] = Counter()
        cold_arrivals = asyncio.Barrier(n)
        flight_run = ScopedSingleFlight.run

        async def observe_flight(
            flight: ScopedSingleFlight[WarehouseQueryResult],
            key: str,
            op: Callable[[], Awaitable[WarehouseQueryResult]],
        ) -> WarehouseQueryResult:
            joined[key] += 1
            # Align cold misses at admission, before any warehouse worker or permit.
            await asyncio.wait_for(cold_arrivals.wait(), timeout=20)
            return await flight_run(flight, key, op)

        async def counted(
            *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
        ) -> WarehouseQueryResult:
            for region in ("east", "west"):
                if f"'{region}'" in (decision.compiled_sql or ""):
                    counts[region] += 1
            return await execute(
                decision=decision, max_payload_bytes=max_payload_bytes, cancel_handle=cancel_handle
            )

        async def rows(i: int, hot: bool) -> None:
            name = WEST if i % 2 else EAST
            out = await self.sql(name)
            require(out["result"]["rows"] == [[700 if i % 2 else 200]], "RLS_SCOPE")
            if hot:
                require(out["cache_status"] == "HIT", "CACHE_HIT")

        with (
            patch.object(warehouse, "execute", counted),
            patch.object(ScopedSingleFlight, "run", observe_flight),
        ):
            cold = await wave(n, lambda i: rows(i, False))
            hot = await wave(n, lambda i: rows(i, True))
        require(counts == {"east": 1, "west": 1}, "WAREHOUSE_EXECUTIONS")
        require(sorted(joined.values()) == [n // 2, n // 2], "COLD_FLIGHT_OVERLAP")
        return dict(
            cold=cold,
            hot=hot,
            warehouse_executions=dict(counts),
            joined_requests=sorted(joined.values()),
        )

    async def revocation(self) -> Json:
        n = 4 if self.quick else 60

        entered = Event()
        original = assistant._QueryTools.execute

        async def observed(
            tools: assistant._QueryTools, plan: AssistantPlan, attempt: int
        ) -> AssistantExecutionOutput:
            entered.set()
            return await original(tools, plan, attempt)

        async def reader(i: int) -> None:
            r = await self.http.post(
                "/api/v1/assistant/query", headers=self.headers[EAST], json={"question": QUESTION}
            )
            check_response(EAST, r)
            require(
                r.status_code in (200, 401, 403)
                or (r.status_code == 503 and r.json().get("reason_code") == "AUTH_MISCONFIGURED"),
                "INFLIGHT_STATUS_" + str(r.status_code),
            )
            if r.status_code != 200:
                require(
                    not r.json().get("sql_panel") and not r.json().get("rag_evidence"),
                    "REVOKED_PAYLOAD",
                )
            check_canaries(EAST, r.json())

        async def revoke() -> float:
            require(await asyncio.to_thread(entered.wait, 15), "NO_INFLIGHT_QUERY")
            start = perf_counter()
            await self.request(ADMIN, "/api/v1/admin/accounts/alice.east/revoke", body={})
            return (perf_counter() - start) * 1000

        with patch.object(assistant._QueryTools, "execute", observed):
            results = await asyncio.gather(wave(n, reader), revoke(), return_exceptions=True)
        for v in results:
            if isinstance(v, BaseException):
                raise v

        async def after(i: int) -> None:
            await self.request(
                EAST, "/api/v1/assistant/query", body={"question": QUESTION}, code=401
            )
            out = await self.query(WEST)
            require(
                out["status"] == "OK" and out["sql_panel"]["rows"] == [[700]], "UNAFFECTED_REGION"
            )

        post = await wave(n, after)
        await self.login(EAST)
        return dict(during=results[0], revoke_ms=results[1], after=post, rejected=n, unaffected=n)

    async def swap(self) -> Json:
        published = 0
        stale = 0
        generations = [(80, 120), (140, 180), (140, 280)]

        async def publish(verified: bool) -> Json:
            staged = await self.request(
                ADMIN,
                "/api/workbench/pipelines/stage",
                body=dict(domain_id="sales", verified=verified),
            )
            return dict(
                await self.request(
                    ADMIN,
                    "/api/v1/swaps/shadow",
                    body=staged["swap_request"],
                    code=200 if verified else 422,
                )
            )

        async def writer() -> None:
            nonlocal published
            for i in range(2):
                if i:
                    blocked = await publish(False)
                    require(blocked.get("reason_code") == "MASKING_NOT_VERIFIED", "QUALITY_BLOCK")
                    rt = self.stack.runtime
                    with rt.lock:
                        batch = rt.batches[rt.pipelines["sales"].raw]
                        batch[0] = dict(batch[0], amount=280)
                receipt = (await publish(True))["entity"]
                published = i + 1
                require(
                    receipt["new_domain_epoch"] == receipt["previous_domain_epoch"] + 1,
                    "SWAP_EPOCH",
                )
                require(
                    (await self.sql(EAST))["result"]["rows"] == [[320 if not i else 420]],
                    "PUBLISHED_GENERATION",
                )
            finished.set()

        finished = asyncio.Event()
        read_count = 0

        async def read(i: int) -> None:
            nonlocal stale, read_count
            rounds = 0
            while rounds < 2 or not finished.is_set():
                rounds += 1
                read_count += 1
                floor = published
                name = FIN if i % 2 else EAST
                expr = (
                    "SELECT AVG(margin) AS value FROM derived.finance_revenue_ledger_masked"
                    if name == FIN
                    else "SELECT amount FROM derived.sales_orders_masked ORDER BY amount"
                )
                out = await self.data.execute_governed_sql(self.people[name], uuid4().hex, sql=expr)
                check_canaries(name, out.model_dump(mode="json"))
                if out.reason_code == "STALE_AUTHORIZATION_EPOCH" and out.result is None:
                    stale += 1
                    continue
                require(out.result is not None and out.status == "OK", "GENERATION_STATUS")
                assert out.result is not None
                values = tuple(row[0] for row in out.result.rows)
                require(
                    values == (20,) if name == FIN else values in generations[floor:],
                    "GENERATION_READ",
                )

        async with asyncio.TaskGroup() as tasks:
            batch = tasks.create_task(wave(4 if self.quick else 24, read))
            tasks.create_task(writer())
        return dict(
            readers=batch.result(),
            post_commit_values=[320, 420],
            quality_blocks=1,
            stale_denials=stale,
            sql_reads=read_count,
        )

    async def knowledge(self) -> Json:
        cfg = await self.request(ADMIN, "/api/workbench/config")
        doc = cfg["sales_document_id"]
        retrieval_states: Counter[str] = Counter()
        answer_states: Counter[str] = Counter()

        async def search(*, during: bool = False) -> list[Json]:
            from services.control_plane.schemas.contracts import DocumentVersionConstraints

            r = await self.rag.search_domain_docs(
                principal=self.people[EAST],
                trace_id=uuid4().hex,
                query=QUESTION,
                requested_domains=["sales"],
                document_version_constraints=DocumentVersionConstraints(document_id=doc),
            )
            check_canaries(EAST, r.model_dump(mode="json"))
            if during:
                retrieval_states[r.status + " / " + r.reason_code] += 1
                require(r.status in ("OK", "EMPTY", "DEGRADED"), "HOT_UPDATE_WRONG_SCOPE")
            return [x.model_dump(mode="json") for x in r.evidence_items]

        def fingerprint(x: Json) -> str:
            return sha256(
                json.dumps(
                    [x["content"], x["evidence_type"], x["source_anchor"]],
                    sort_keys=True,
                    ensure_ascii=False,
                ).encode()
            ).hexdigest()

        old = await search()
        baseline = await self.query(EAST)
        require(baseline["status"] == "OK", "INITIAL_ANSWER")
        old_fragments = {fingerprint(x) for x in [*old, *baseline["rag_evidence"]]}
        require(old, "ORIGINAL_EVIDENCE")
        old_versions = {(x["revision_id"], x["content_hash"]) for x in old}
        old_hash = sha256((self.stack.root / "sales/revenue_policy.md").read_bytes()).hexdigest()
        require(all(digest == old_hash for _, digest in old_versions), "OLD_CONTENT_HASH")
        text = (
            "华东销售额 east_region_revenue 渠道返利月结新规。Formula: SUM(amount - refund_amount)"
        )

        async def writer() -> tuple[Json, float]:
            start = perf_counter()
            rec = await self.request(
                ADMIN,
                "/api/v1/knowledge/ingest",
                body=dict(
                    domain_id="sales",
                    asset_id="sales_policy_asset",
                    binding_id="sales_policy_file",
                    document_id=doc,
                    relative_file_name="revenue_policy.md",
                    document_version="v2",
                    content_text=text,
                ),
            )
            return rec["entity"]["sync_receipt"], (perf_counter() - start) * 1000

        versions = set()
        seen_fragments: set[tuple[str, str, str]] = set()

        async def reader(i: int) -> None:
            if i % 2:
                q = await self.query(EAST)
                answer_states[q["status"]] += 1
                require(q["status"] in ("OK", "PARTIAL_OK", "DENIED"), "KNOWLEDGE_QUERY_STATUS")
                evidence = q["rag_evidence"]
            else:
                evidence = await search(during=True)
            for x in evidence:
                require(x["document_id"] == doc, "DOCUMENT_SCOPE")
                pair = (x["revision_id"], x["content_hash"])
                versions.add(pair)
                seen_fragments.add((*pair, fingerprint(x)))
                if pair not in old_versions:
                    require("渠道返利月结新规" in x["content"], "PARTIAL_FILE")

        async with asyncio.TaskGroup() as tasks:
            reads = tasks.create_task(wave(4 if self.quick else 50, reader))
            write = tasks.create_task(writer())
        receipt, duration = write.result()
        pair = (receipt["observed_revision_id"], receipt["observed_content_hash"])
        final = []
        for _ in range(3):
            readback = await search()
            require(readback, "POST_SYNC_EMPTY")
            final.extend(readback)
        require(versions, "NO_CONCURRENT_EVIDENCE")
        require(
            pair not in old_versions
            and pair[1] == sha256(text.encode()).hexdigest()
            and versions <= old_versions | {pair}
            and final
            and all(
                (x["revision_id"], x["content_hash"]) == pair and "渠道返利月结新规" in x["content"]
                for x in final
            ),
            "REVISION_FENCE",
        )
        new_fragments = {fingerprint(x) for x in final}
        require(
            all(
                fp in (new_fragments if (rev, digest) == pair else old_fragments)
                for rev, digest, fp in seen_fragments
            ),
            "FRAGMENT_CONTENT_MISMATCH",
        )
        return dict(
            readers=reads.result(),
            sync_ms=round(duration, 3),
            observed_versions=len(versions),
            retrieval_states=dict(retrieval_states),
            answer_states=dict(answer_states),
            post_sync_reads=3,
        )

    async def terminal(self) -> Json:
        # Fixed read-only input shapes on this exclusively owned stack.
        case_counts: Counter[str] = Counter()
        witness_trace = uuid4().hex
        witness_cancelled = Event()
        search = AtlasRagMcpClient.search_domain_docs

        async def hold_witness(client: AtlasRagMcpClient, **kwargs: Any) -> Any:
            if kwargs["trace_id"] != witness_trace:
                return await search(client, **kwargs)
            try:
                await search(client, **kwargs)
                await asyncio.Future[None]()
            except asyncio.CancelledError:
                witness_cancelled.set()
                raise

        n = len(TERMINAL_CASES) if self.quick else 20
        times = []
        cancellations = 0
        settle_times: list[float] = []
        unfinished = 0
        legitimate: list[float] = []
        traces: list[str] = []
        settle = fanout._settle

        async def observed_settle(tasks: set[asyncio.Task[fanout._Response]]) -> None:
            nonlocal unfinished
            pending = any(not t.done() for t in tasks)
            start = perf_counter()
            await settle(tasks)
            unfinished += sum(not t.done() for t in tasks)
            if pending:
                settle_times.append((perf_counter() - start) * 1000)

        async def run(i: int) -> None:
            nonlocal cancellations
            if i % 2:
                start = perf_counter()
                q = await self.query(WEST)
                legitimate.append((perf_counter() - start) * 1000)
                require(
                    q["status"] == "OK" and q["sql_panel"]["rows"] == [[700]], "LEGAL_STARVATION"
                )
                return
            start = perf_counter()
            label, query = TERMINAL_CASES[i // 2 % len(TERMINAL_CASES)]
            if i == 0:
                q = await self.request(
                    EAST,
                    "/api/v1/assistant/query",
                    body={"question": QUESTION, "sql_override": query},
                    trace=witness_trace,
                )
                require(
                    q["trace_id"] == witness_trace
                    and q["sibling_cancelled"]
                    and witness_cancelled.is_set(),
                    "CANCELLATION_WITNESS",
                )
            else:
                q = await self.query(EAST, sql_override=query)
            times.append((perf_counter() - start) * 1000)
            check_terminal(q)
            case_counts[label] += 1
            cancellations += int(q["sibling_cancelled"])
            traces.append(q["trace_id"])

        with (
            patch.object(fanout, "_settle", observed_settle),
            patch.object(AtlasRagMcpClient, "search_domain_docs", hold_witness),
        ):
            batch = await wave(2 * n, run)
        require(
            unfinished == 0 and bool(settle_times) and witness_cancelled.is_set(),
            "UNSETTLED_BRANCH",
        )
        with self.stack.runtime.uow() as u:
            u.set_read_only()
            for trace in traces:
                audit = u.audit_traces.get_by_trace_id(trace)
                require(
                    audit.status_code == "TERMINAL_BLOCK"
                    and audit.retry_class == "TERMINAL_BLOCK"
                    and not audit.local_citation_ids
                    and not audit.rag_revision_ids
                    and not audit.web_invoked,
                    "TERMINAL_AUDIT",
                )

        return dict(
            mixed=batch,
            legal=quantiles(legitimate),
            audits=len(traces),
            unfinished_branches=unfinished,
            cancellation_settlement=quantiles(settle_times) if settle_times else None,
            denial_counts=dict(case_counts),
            denied_requests=n,
            legal_requests=n,
            siblings_cancelled=cancellations,
            controlled_cancellation_witnesses=int(witness_cancelled.is_set()),
            terminal_response_including_settlement=quantiles(times),
        )
