"""HTTP request oracles for the synthetic finance workload."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from time import perf_counter
from typing import get_args

import httpx

from benchmarks.business_load import nearest_rank
from benchmarks.capacity import Kind, Window
from services.assistant.state import Status
from services.control_plane.schemas.contracts import CompiledSqlDecision
from services.data_mcp.executor import (
    CancelHandle,
    PostgresWarehouseReadOnlyExecutor,
    WarehouseQueryResult,
)
from tests.stage16.signals import Footprint, operations, values


@dataclass(repr=False)
class Reads:
    """Only the central Data MCP event loop writes these counters. No SQL or row values logged."""

    driver: PostgresWarehouseReadOnlyExecutor
    pages: int = 0
    rows: int = 0
    sums_ms: list[int] = field(default_factory=list)
    failed_ms: list[int] = field(default_factory=list)

    @property
    def aggregates(self) -> int:
        return len(self.sums_ms)

    def diagnostics(self, offset: int) -> str:
        calls = self.sums_ms[offset:]
        times = f"{nearest_rank(calls, 95)}/{max(calls)}" if calls else "NA"
        return f"sum_driver_ms_p95_max={times} driver_errors={len(self.failed_ms)} longest_error_ms={max(self.failed_ms, default=0)}"

    async def execute(
        self, *, decision: CompiledSqlDecision, max_payload_bytes: int, cancel_handle: CancelHandle
    ) -> WarehouseQueryResult:
        start = perf_counter()
        try:
            result = await self.driver.execute(
                decision=decision, max_payload_bytes=max_payload_bytes, cancel_handle=cancel_handle
            )
        except BaseException:
            self.failed_ms.append(round((perf_counter() - start) * 1000))
            raise
        assert decision.enforced_timeout_ms == 5000
        if result.columns == ("order_id", "amount", "refund_amount"):
            self.pages += 1
            self.rows += result.row_count
        else:
            assert len(result.columns) == 1 and result.row_count == 1
            self.sums_ms.append(round((perf_counter() - start) * 1000))
        return result


@dataclass(repr=False)
class Traffic:
    client: httpx.AsyncClient
    routes: list[str]
    credentials: list[str]
    metrics: str
    ref: str
    table: str
    orders: int
    cache_hits: int = 0
    completed_queries: int = 0
    rejected: int = 0
    requests: int = 0
    scrape_gate: asyncio.Lock = field(init=False, default_factory=asyncio.Lock)

    async def visit(self, i: int, kind: Kind) -> str:
        # In 100 blocks of five arrivals, rotate each report slot by 20 people.
        # Each person asks once and reads once on each of the four replicas.
        block, slot = divmod(i, 5)
        return await self.send(i, kind, owner=block + 20 * slot)

    async def send(self, i: int, kind: Kind, *, owner: int | None = None) -> str:
        self.requests += 1
        # Rotate the identity-to-replica assignment after each twenty requests.
        who = (i // 5 if kind == "query" else i) + i // 20
        credential = self.credentials[(who if owner is None else owner) % len(self.credentials)]
        url = self.routes[i % len(self.routes)] + "/api/v1/"
        headers = {"Authorization": credential}
        try:
            if kind == "report":
                response = await self.client.get(url + "reports/" + self.ref, headers=headers)
            else:
                q = {
                    "question": "本期销售额",
                    "metric_code": "revenue",
                    "metric_domain_id": "sales",
                    "sql_override": f"SELECT SUM(amount) AS value FROM {self.table} WHERE report_month = '2026-09'",
                }
                response = await self.client.post(url + "assistant/query", headers=headers, json=q)
        except httpx.TransportError:
            return "transport"
        if len(response.headers.get("X-Request-Id", "")) != 32:
            return "missing_request_id"
        if response.status_code == 429 and response.headers.get("Retry-After") == "1":
            if response.json().get("reason_code") in ("QUERY_CAPACITY", "HTTP_CAPACITY"):
                self.rejected += 1
                return "admission"
            return "other_429"
        if response.status_code != 200:
            return f"status_{response.status_code}"
        body = response.json()
        if kind == "report":
            ok = body.get("sequence") == 1 and body.get("amount_cents") == self.orders * 1200
        else:
            try:
                amount = Decimal(str(body["sql_panel"]["rows"][0][0]))
            except (KeyError, IndexError, TypeError, InvalidOperation):
                status = body.get("status")
                if status in get_args(Status):
                    return f"no_amount_{status}"
                return "no_amount"
            ok = (
                amount == 12 * self.orders
                and body.get("status") == "OK"
                and body.get("synthesizer_mode") == "api"
            )
            if ok:
                self.completed_queries += 1
                self.cache_hits += int(body["sql_panel"]["cache_hit"] is True)
        return "ok" if ok else "incorrect"

    async def warmup(self) -> None:
        for i in range(len(self.credentials)):
            assert await self.send(i, "report") == "ok"
            result = await self.send(i * 5, "query")
            assert result == "ok", result

    async def overload(self) -> int:
        previous = self.rejected
        burst = await asyncio.gather(
            *(self.send(i, "query") for i in range(48)), *(self.send(i, "report") for i in range(4))
        )
        assert set(burst[:48]) == {"ok", "admission"}, burst
        assert burst[-4:] == ["ok"] * 4
        assert await self.send(0, "query") == "ok"
        assert await self.send(0, "report") == "ok"
        return self.rejected - previous

    async def scrape(self, at: int = 0) -> str:
        async with self.scrape_gate:
            r = await self.client.get(
                self.routes[at] + "/internal/metrics",
                headers={"Authorization": "Bearer " + self.metrics},
            )
        assert r.status_code == 200
        assert values(r.text, "atlas_queue_snapshot_up") == [1]
        return r.text

    async def footprint(self) -> Footprint | None:
        pages = [await self.scrape(i) for i in range(len(self.routes))]
        return await asyncio.to_thread(Footprint.total, pages)

    async def monitor(self, first: Footprint | None, seconds: int) -> str:
        if first is None:
            return "api_footprint=unavailable"
        samples = [first]
        clock = asyncio.get_running_loop().time
        start = clock()
        for offset in [*range(60, seconds, 60), seconds]:
            await asyncio.sleep(max(0.0, start + offset - clock()))
            point = await self.footprint()
            assert point is not None
            samples.append(point)
        return Footprint.summarize(samples)

    async def validate(self, window: Window, log: Callable[[str], None]) -> None:
        if all(row.result in ("ok", "admission") for row in window.samples):
            assert any(row.result == "ok" for row in window.samples)
            return
        # Never turn failed answers into successful throughput or a capacity rejection.
        log(await self.timings())
        raise AssertionError("Unexpected response in arrival window")

    async def timings(self) -> str:
        snapshots = [await self.scrape(i) for i in range(len(self.routes))]
        return operations(snapshots)

    async def check_counts(self) -> str:
        calls = accepted = denied = transactions = answered = 0.0
        hits = db_wait = 0.0
        for i in range(len(self.routes)):
            page = await self.scrape(i)
            calls += sum(values(page, "atlas_http_requests_total"))
            successful = sum(
                values(page, "atlas_query_responses_total", status="OK", sql_result="rows")
            )
            cached = sum(
                values(page, "atlas_query_responses_total", status="OK", sql_result="cached")
            )
            successful += cached
            hits += cached
            assert successful == sum(values(page, "atlas_query_responses_total"))
            answered += successful
            accepted += sum(
                values(
                    page,
                    "atlas_operation_duration_seconds_count",
                    operation="model.transport",
                    result="ok",
                )
            )
            denied += sum(values(page, "atlas_capacity_rejections_total"))
            transactions += sum(
                values(page, "atlas_operation_duration_seconds_count", operation="db.checkout")
            )
            db_wait += sum(
                values(page, "atlas_operation_duration_seconds_sum", operation="db.checkout")
            )
            assert sum(values(page, "atlas_operation_inflight")) == 0
        assert (
            calls == self.requests
            and accepted == answered == self.completed_queries
            and denied == self.rejected
            and hits == self.cache_hits
        )
        assert transactions > 0
        return f"http={int(calls)} models={int(accepted)} rejected={int(denied)} db_wait_ms_per_checkout={db_wait * 1000 / transactions:.3f}"
