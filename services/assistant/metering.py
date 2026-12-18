"""Bind a request's billing identity to its model port, outside serializable graph state."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.quota import Phase
from services.control_plane.services.quota import QuotaService, Verify


@dataclass(frozen=True)
class BillingSession:
    quota: QuotaService
    verify: Verify


@dataclass(frozen=True)
class _Call:
    session: BillingSession
    principal: Principal
    trace: str
    phase: Phase
    check_grants: Verify


_scope: ContextVar[_Call | None] = ContextVar("model_billing", default=None)


@contextmanager
def billing_scope(
    session: BillingSession | None, p: Principal, trace: str, phase: Phase, check: Verify
) -> Iterator[None]:
    token = _scope.set(_Call(session, p, trace, phase, check) if session else None)
    try:
        yield
    finally:
        _scope.reset(token)


class Meter:
    def __init__(self, call: _Call | None, ref: str) -> None:
        self.call, self.ref = call, ref
        self.actual: int | None = None

    async def mark_sending(self) -> None:
        call = self.call
        if call is None:
            return

        def start() -> bool:
            def verify(tx: ControlPlaneUnitOfWork) -> None:
                call.session.verify(tx)
                call.check_grants(tx)

            return call.session.quota.start(call.principal, self.ref, verify)

        wait = 0.04
        while not await asyncio.to_thread(start):
            await asyncio.sleep(wait)
            wait = min(wait * 1.6, 0.25)

    def usage(self, raw: object) -> None:
        if not isinstance(raw, dict):
            return
        total = raw.get("total_tokens")
        if type(total) is not int or not 1 <= total <= 10**9:
            return
        if "prompt_tokens" in raw or "completion_tokens" in raw:
            prompt, answer = raw.get("prompt_tokens"), raw.get("completion_tokens")
            if (
                type(prompt) is not int
                or type(answer) is not int
                or min(prompt, answer) < 0
                or prompt + answer != total
            ):
                return
        self.actual = total


@asynccontextmanager
async def metered_call(model: str, planned: int) -> AsyncIterator[Meter]:
    call = _scope.get()
    if call is None:
        yield Meter(None, "")
        return
    service = call.session.quota
    # Only the successful owner of this reservation may close it. A duplicate trace
    # must never release the original call's hold, even when its task is cancelled.
    pending = asyncio.create_task(
        asyncio.to_thread(service.reserve, call.principal, call.trace, call.phase, model, planned)
    )
    try:
        charge = await asyncio.shield(pending)
    except asyncio.CancelledError:
        charge = await pending
        await asyncio.shield(asyncio.to_thread(service.finish, call.principal, charge.record_id))
        raise
    meter = Meter(call, charge.record_id)
    try:
        yield meter
    finally:
        await asyncio.shield(
            asyncio.to_thread(service.finish, call.principal, charge.record_id, meter.actual)
        )
