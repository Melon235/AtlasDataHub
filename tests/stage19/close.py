"""All human actions use the shared-session HTTP routes. Only workers run directly."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from time import perf_counter
from uuid import uuid4

import httpx

from services.control_plane.schemas.contracts import FrozenContractModel, Principal
from services.control_plane.schemas.deliveries import DeliveryPage, PostedPart
from services.control_plane.schemas.finance import (
    BookView,
    Closing,
    LoadOrders,
    Position,
    ProposeAdjustment,
    SettlementBatch,
    Source,
    StartBook,
)
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.delivery_work import DeliveryWorker
from tests.stage15.support import APPROVE, CONTROLLER, ERP, confirm, event
from tests.stage17.support import BANK, BANK_ISSUER, ISSUER, SEAL, declaration
from tests.stage19.journal import SalesMonth

ACTORS = (ERP, ISSUER, BANK, BANK_ISSUER, CONTROLLER)


@dataclass(repr=False)
class Journey:
    client: httpx.AsyncClient
    auth: dict[str, dict[str, str]]
    analyst: Principal
    worker: DeliveryWorker
    month: SalesMonth
    log: Callable[[str], None]

    async def call(
        self,
        p: Principal,
        path: str,
        body: FrozenContractModel | None = None,
        *,
        status: int = 200,
        key: str = "",
        put: bool = False,
    ) -> httpx.Response:
        headers = self.auth[p.principal_id].copy()
        if body:
            headers["Idempotency-Key"] = key or uuid4().hex
            headers["Content-Type"] = "application/json"
        method = "PUT" if put else "POST" if body else "GET"
        response = await self.client.request(
            method, path, headers=headers, content=body.model_dump_json() if body else None
        )
        assert response.status_code == status, (method, status, response.status_code)
        assert "no-store" in response.headers["cache-control"]
        return response

    async def change(
        self,
        p: Principal,
        path: str,
        body: FrozenContractModel,
        *,
        key: str = "",
        put: bool = False,
    ) -> CommandResult:
        result = await self.call(p, path, body, key=key, put=put, status=202 if put else 200)
        return CommandResult.model_validate_json(result.content)

    async def balance(self, base: str) -> BookView:
        return BookView.model_validate_json((await self.call(self.analyst, base)).content)

    async def ingest(
        self, base: str, source: Source, issuer: Principal, sender: Principal
    ) -> tuple[str, str]:
        path = base + "/deliveries"
        body = declaration(
            (await self.balance(base)).book, self.month.packets(source), source=source
        )
        uid = (await self.change(issuer, path, body)).entity_id
        url = f"{path}/{uid}"
        packets = self.month.packets(source)
        first = next(packets)

        async def upload(n: int, packet: SettlementBatch) -> CommandResult:
            return await self.change(
                sender, f"{url}/parts/{n}", packet, key=f"{source}-upload-{n}", put=True
            )

        for n, packet in enumerate(packets, 2):
            assert not (await upload(n, packet)).replayed
        progress = DeliveryPage.model_validate_json((await self.call(issuer, url)).content)
        assert progress.missing == (1,)
        await self.call(issuer, url + "/seal", SEAL, status=409)
        original = await upload(1, first)
        replay = await upload(1, first)
        assert replay.replayed and replay.original_trace == original.original_trace
        assert not (await self.change(issuer, url + "/seal", SEAL)).replayed
        self.log(
            f"source={source} missing=1 early_seal=409 replay=1 accepted={body.parts} events={body.expected.events}"
        )
        return url, body.digest

    async def run(self, export_id: str) -> tuple[str, str]:
        row = await self.change(self.analyst, "finance/books", StartBook(export_id=export_id))
        base = f"finance/books/{row.entity_id}"
        for _ in range(self.month.pages):
            row = await self.change(
                self.analyst,
                base + "/orders",
                LoadOrders(expected_version=row.entity_version, export_id=export_id),
            )
        loaded = (await self.balance(base)).book
        assert (loaded.state, loaded.required_sources, loaded.orders, loaded.unresolved) == (
            "OPEN",
            ("BANK", "ERP"),
            self.month.orders,
            self.month.orders,
        )
        self.log(f"loaded={loaded.orders} unresolved={loaded.unresolved} pages={loaded.pages}")
        first = await self.ingest(base, "ERP", ISSUER, ERP)
        second = await self.ingest(base, "BANK", BANK_ISSUER, BANK)
        before = await self.balance(base)
        assert before.book.events == 0
        await self.call(
            CONTROLLER,
            base + "/close",
            confirm(before, expected_events=2 * self.month.orders),
            status=409,
        )

        start = perf_counter()
        commits = 0
        for _ in range(self.month.parts * 2 + 1):
            if not await asyncio.to_thread(self.worker.tick):
                break
            commits += 1
        posting = perf_counter() - start
        for url, digest in (first, second):
            progress = DeliveryPage.model_validate_json((await self.call(CONTROLLER, url)).content)
            assert progress.delivery.state == "POSTED"
            receipt = PostedPart.model_validate_json(
                (await self.call(CONTROLLER, f"{url}/parts/{self.month.parts}/receipt")).content
            )
            assert receipt.prefix == digest
        posted = await self.balance(base)
        book = posted.book
        assert book.events == 2 * self.month.orders
        assert (
            book.unresolved == 2
            and book.payments - book.returned == self.month.net == posted.expected_close_cents
        )
        await self.call(CONTROLLER, base + "/close", confirm(posted), status=409)
        self.log(
            f"posted={book.events} commits={commits} posting_s={posting:.3f} net_cents={posted.expected_close_cents} differences=2 unreviewed_close=409"
        )
        for n in (1, 2):
            path = f"{base}/orders/{n}"
            order = Position.model_validate_json((await self.call(self.analyst, path)).content)
            assert order.difference == "REFUND_AMOUNT" and order.state == "OPEN"
            assert order.returned - order.refunds == (-1 if n == 1 else 1)
            proposal = await self.change(
                self.analyst,
                path + "/adjustments",
                ProposeAdjustment(
                    expected_version=order.version,
                    accept="SALES",
                    reason="逐单核实银行回单的退款分配差额",
                ),
            )
            verdict = f"{base}/adjustments/{proposal.entity_id}/decisions"
            await self.call(self.analyst, verdict, APPROVE, status=403)
            await self.change(CONTROLLER, verdict, APPROVE)
        verified = await self.balance(base)
        assert (verified.book.unresolved, verified.book.adjusted, verified.book.cash_delta) == (
            0,
            2,
            0,
        )
        await self.call(CONTROLLER, base + "/close", confirm(posted), status=409)
        final = await self.change(
            CONTROLLER, base + "/close", confirm(verified), key="close-reviewed"
        )
        replay = await self.change(
            CONTROLLER, base + "/close", confirm(verified), key="close-reviewed"
        )
        assert replay.replayed and replay.entity_id == final.entity_id
        history = base + "/closings/1"
        closing = Closing.model_validate_json((await self.call(CONTROLLER, history)).content)
        assert (
            closing.record_id == final.entity_id
            and closing.snapshot.expected_close_cents == self.month.net
        )
        assert (
            closing.snapshot.book.state == "CLOSED"
            and closing.snapshot.book.events == 2 * self.month.orders
        )
        late = SettlementBatch(
            source="BANK", entries=(event(2, 50, "late-bank-return", refund=True, month=10),)
        )
        await self.change(BANK, base + "/settlements", late)
        await self.change(BANK, base + "/settlements", late)
        assert (await self.balance(base)).book.late_refunds == 50
        assert (
            Closing.model_validate_json((await self.call(CONTROLLER, history)).content) == closing
        )
        self.log(
            f"approved=2 self_review=403 stale_close=409 closed_cents={closing.snapshot.expected_close_cents} revisions=1 next_period_cents=50"
        )
        return base, second[0]
