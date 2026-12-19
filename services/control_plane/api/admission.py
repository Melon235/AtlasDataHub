"""Fail fast before borrowing a DB connection. Keep room for non-model work."""

import os
import re
from threading import Lock

from starlette.datastructures import MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

_PART = re.compile(r"/api/v1/finance/books/[^/]+/deliveries/[^/]+/parts/[^/]+")
_SYNC = re.compile(r"/api/v1/finance/books/[^/]+/settlements")


def limits() -> tuple[int, int, int]:
    slots = int(os.getenv("ATLAS_HTTP_INFLIGHT", "16"))
    queries = int(os.getenv("ATLAS_QUERY_INFLIGHT", str(max(1, slots // 2))))
    if not 1 <= queries < slots <= 1024:
        raise ValueError("Require 1 <= query slots < HTTP slots <= 1024")
    writes = int(os.getenv("ATLAS_SETTLEMENT_INFLIGHT", str(max(1, slots - queries - 1))))
    if not 1 <= writes < slots:
        raise ValueError("Require 1 <= settlement slots < HTTP slots")
    return slots, queries, writes


class Admission:
    def __init__(self, app: ASGIApp, bounds: tuple[int, int, int]) -> None:
        self.app = app
        self.slots, self.queries, self.writes = bounds
        self.lock = Lock()
        self.active = 0
        self.asking = 0
        self.writing = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in ("/healthz", "/internal/metrics"):
            await self.app(scope, receive, send)
            return
        path = scope["path"].rstrip("/")
        method = scope["method"]
        query = path == "/api/v1/assistant/query" and method == "POST"
        settlement = (method == "PUT" and _PART.fullmatch(path) is not None) or (
            method == "POST" and _SYNC.fullmatch(path) is not None
        )
        reason = ""
        with self.lock:
            # Reserve one slot for ordinary requests even when the two
            # workload budgets overlap. There is no waiting list here.
            reserved = self.asking + self.writing >= self.slots - 1
            if query and (reserved or self.asking >= self.queries):
                reason = "QUERY_CAPACITY"
            elif settlement and (reserved or self.writing >= self.writes):
                reason = "SETTLEMENT_CAPACITY"
            elif self.active >= self.slots:
                reason = "HTTP_CAPACITY"
            else:
                self.active += 1
                self.asking += int(query)
                self.writing += int(settlement)
        if reason:
            scope["atlas.capacity"] = reason
            await JSONResponse(
                {"status": "DENIED", "reason_code": reason},
                status_code=429,
                headers={"Retry-After": "1", "Cache-Control": "no-store"},
            )(scope, receive, send)
            return

        async def private_response(message: Message) -> None:
            # A validation error or conflict may be produced outside the staff
            # route handler. Apply the same policy to those responses too.
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["Cache-Control"] = "no-store"
            await send(message)

        try:
            await self.app(
                scope, receive, private_response if path.startswith("/api/v1/finance/") else send
            )
        finally:
            with self.lock:
                self.active -= 1
                self.asking -= int(query)
                self.writing -= int(settlement)
