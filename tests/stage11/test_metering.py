"""Provider deadlines and cancellations use durable holds without retrying a send."""

import asyncio
from collections.abc import Callable, Coroutine
from threading import Event
from unittest.mock import patch

import httpx
import pytest

from services.assistant.llm_adapter import (
    IntranetSynthesisError,
    OpenAiCompatibleLlmConfig,
    _completion,
)
from services.assistant.metering import BillingSession, billing_scope
from services.control_plane.schemas.quota import Charge, Limits
from services.control_plane.services.quota import QuotaDenied, QuotaService
from tests.stage8.test_access import READER
from tests.stage11.test_quota import reserve, service

BUDGET = Limits(user_tokens=100000, department_tokens=200000, queue_seconds=2)


async def call(
    s: QuotaService,
    handler: Callable[[httpx.Request], Coroutine[None, None, httpx.Response]],
    *,
    timeout: float = 1,
) -> None:
    cfg = OpenAiCompatibleLlmConfig(
        enabled=True, endpoint_url="http://127.0.0.1/completions", timeout_seconds=timeout
    )
    with billing_scope(
        BillingSession(s, lambda tx: None), READER, "unique", "ANSWER", lambda tx: None
    ):
        await _completion(
            cfg, httpx.MockTransport(handler), {"messages": [{"content": "private prompt"}]}
        )


async def wait_for_queue(s: QuotaService) -> None:
    async with asyncio.timeout(5):
        while s.usage(READER).waiting != 1:
            await asyncio.sleep(0.005)


@pytest.mark.parametrize(
    "case",
    [
        "timeout",
        "cancel",
        "no_usage",
        "boolean",
        "inconsistent",
        "invalid_answer",
        "rate_limited",
        "valid",
    ],
)
async def test_sent_request_is_accounted_even_when_reply_is_unusable(case: str) -> None:
    s = service(BUDGET)
    started = asyncio.Event()
    calls = []

    async def provider(req: httpx.Request) -> httpx.Response:
        calls.append(req.headers["X-Client-Request-Id"])
        started.set()
        if case in ("timeout", "cancel"):
            await asyncio.sleep(5)
        if case == "rate_limited":
            return httpx.Response(429)
        usage = {"total_tokens": 37, "prompt_tokens": 22, "completion_tokens": 15}
        if case == "no_usage":
            usage = {}
        if case == "boolean":
            usage = {"total_tokens": True}
        if case == "inconsistent":
            usage["total_tokens"] = 5
        return httpx.Response(
            200,
            json={
                "usage": usage,
                "choices": [{"message": {"content": "bad" if case == "invalid_answer" else "{}"}}],
            },
        )

    task = asyncio.create_task(call(s, provider, timeout=0.06 if case == "timeout" else 2))
    await asyncio.wait_for(started.wait(), 3)
    if case == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    elif case in ("timeout", "invalid_answer", "rate_limited"):
        with pytest.raises(IntranetSynthesisError):
            await task
    else:
        await task
    (charge,) = s.history(READER)
    assert calls == [charge.record_id] and s.usage(READER).running == 0
    assert "private prompt" not in charge.model_dump_json()
    if case in ("valid", "invalid_answer"):
        assert charge.state == "SETTLED" and charge.actual == 37
        assert s.usage(READER).user_held == 0 and s.usage(READER).user_spent == 37
    else:
        assert charge.state == "UNKNOWN" and s.usage(READER).user_held == charge.planned


@pytest.mark.parametrize("case", ["cancel", "timeout", "promoted"])
async def test_waiting_does_not_hold_database_transaction_or_provider_deadline(case: str) -> None:
    s = service(BUDGET.model_copy(update={"queue_seconds": 1}))
    holder = reserve(s)
    assert s.start(READER, holder.record_id)
    calls = []

    async def provider(req: httpx.Request) -> httpx.Response:
        calls.append(req.headers["X-Client-Request-Id"])
        return httpx.Response(
            200, json={"usage": {"total_tokens": 3}, "choices": [{"message": {"content": "{}"}}]}
        )

    pending = asyncio.create_task(call(s, provider, timeout=0.05))
    await wait_for_queue(s)
    if case == "cancel":
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
    elif case == "timeout":
        with pytest.raises(QuotaDenied, match="QUEUE_TIMEOUT"):
            await pending
    else:
        await asyncio.sleep(0.12)
        s.finish(READER, holder.record_id, 51)
        await pending
        assert len(calls) == 1 and s.usage(READER).user_spent == 54
        return
    state = s.usage(READER)
    assert (
        calls == []
        and state.running == 1
        and not state.waiting
        and state.user_held == holder.planned
    )
    assert {c.state for c in s.history(READER)} == {"SENT", "REFUNDED"}


async def test_cancel_during_reservation_waits_for_owner_then_refunds() -> None:
    s = service(BUDGET)
    entered = Event()
    proceed = Event()
    original = s.reserve

    def delay(*args: object) -> Charge:
        entered.set()
        assert proceed.wait(timeout=4)
        return original(READER, "unique", "ANSWER", "internal", 100)

    async def unexpected(_: httpx.Request) -> httpx.Response:
        raise AssertionError("cancelled before send")

    with patch.object(s, "reserve", side_effect=delay):
        pending = asyncio.create_task(call(s, unexpected))
        assert await asyncio.to_thread(entered.wait, 3)
        pending.cancel()
        await asyncio.sleep(0)
        proceed.set()
        with pytest.raises(asyncio.CancelledError):
            await pending
    (row,) = s.history(READER)
    assert row.state == "REFUNDED" and s.usage(READER).user_held == 0
