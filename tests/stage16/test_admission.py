import asyncio
from collections import Counter
from typing import Literal

import httpx
import pytest
from fastapi import FastAPI

from benchmarks.capacity import Sample, Window, fixed_rate
from services.control_plane.api.admission import Admission, limits
from services.control_plane.database import ControlPool
from tests.stage16.traffic import Traffic


async def test_reject_before_the_handler_and_release_on_cancellation() -> None:
    app = FastAPI()
    app.add_middleware(Admission, bounds=(2, 1, 1))
    entered = asyncio.Event()
    hold = asyncio.Event()
    count = 0

    @app.post("/api/v1/assistant/query")
    async def ask() -> str:
        nonlocal count
        count += 1
        entered.set()
        await hold.wait()
        return "answer"

    @app.get("/api/v1/reports")
    async def reports() -> str:
        return "report"

    @app.get("/api/v1/slow")
    async def slow() -> str:
        entered.set()
        await hold.wait()
        return "done"

    @app.get("/healthz")
    async def health() -> str:
        return "ready"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        pending = asyncio.create_task(client.post("/api/v1/assistant/query"))
        await asyncio.wait_for(entered.wait(), 2)
        reject = await client.post("/api/v1/assistant/query")
        assert reject.status_code == 429 and reject.headers["Retry-After"] == "1"
        assert reject.json()["reason_code"] == "QUERY_CAPACITY" and count == 1
        assert (await client.get("/api/v1/reports")).json() == "report"
        entered.clear()
        other = asyncio.create_task(client.get("/api/v1/slow"))
        await asyncio.wait_for(entered.wait(), 2)
        assert (await client.get("/api/v1/reports")).json()["reason_code"] == "HTTP_CAPACITY"
        assert (await client.get("/healthz")).is_success
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        hold.set()
        assert (await other).is_success
        assert (await client.post("/api/v1/assistant/query")).is_success and count == 2


def test_budget_reserves_capacity_for_non_model_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    assert limits() == (16, 8, 7)
    monkeypatch.setenv("ATLAS_HTTP_INFLIGHT", "6")
    monkeypatch.setenv("ATLAS_QUERY_INFLIGHT", "6")
    with pytest.raises(ValueError):
        limits()
    monkeypatch.setenv("ATLAS_QUERY_INFLIGHT", "3")
    assert limits() == (6, 3, 2)
    with pytest.raises(ValueError):
        ControlPool("unused", size=0)


def test_report_does_not_treat_rejections_as_good_throughput_or_hide_minute_order() -> None:
    group = Window(
        [
            Sample("query", "admission", 1, 0, 0),
            Sample("report", "ok", 80, 10, 60),
            Sample("report", "ok", 120, 40, 2),
            Sample("query", "transport", 300, 20, 65),
        ],
        66,
        2,
    )
    summary = group.summary()
    assert "report=2/2" in summary and "query=0/2" in summary and "ok_s=0.03" in summary
    assert "lag_p99_ms=40" in summary and "report_minute_p95=120,80" in summary


async def test_visitors_each_ask_once_and_read_once_per_replica() -> None:
    queries: Counter[str] = Counter()
    reports: Counter[tuple[str, str]] = Counter()

    def respond(request: httpx.Request) -> httpx.Response:
        person = request.headers["Authorization"]
        headers = {"X-Request-Id": "a" * 32}
        if request.method == "POST":
            queries[person] += 1
            return httpx.Response(
                200,
                headers=headers,
                json={
                    "status": "OK",
                    "synthesizer_mode": "api",
                    "sql_panel": {"rows": [[12]], "cache_hit": False},
                },
            )
        reports[person, request.url.host] += 1
        return httpx.Response(200, headers=headers, json={"sequence": 1, "amount_cents": 1200})

    users = [f"visitor-{i}" for i in range(100)]
    hosts = [f"replica-{i}" for i in range(4)]
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        traffic = Traffic(client, ["http://" + h for h in hosts], users, "", "ref", "orders", 1)
        for i in range(500):
            assert await traffic.visit(i, "query" if i % 5 == 0 else "report") == "ok"
    assert queries == Counter(users)
    assert reports == Counter((person, host) for person in users for host in hosts)


async def test_saturated_client_accounts_for_all_planned_arrivals() -> None:
    gate = asyncio.Event()

    async def run(i: int, kind: Literal["report", "query"]) -> str:
        await gate.wait()
        return "ok"

    asyncio.get_running_loop().call_later(1.25, gate.set)
    window = await fixed_rate(run, 1, 20, max_pending=1)
    assert len(window.samples) == 20 and window.peak == 1
    assert sum(s.result == "client_overflow" for s in window.samples) == 19
    assert max(s.duration_ms for s in window.samples) >= 1000
