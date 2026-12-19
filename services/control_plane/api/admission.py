"""Fail fast before borrowing a DB connection. Keep room for non-model work."""

import os
from threading import Lock

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send


def limits() -> tuple[int, int]:
    slots = int(os.getenv("ATLAS_HTTP_INFLIGHT", "16"))
    queries = int(os.getenv("ATLAS_QUERY_INFLIGHT", str(max(1, slots // 2))))
    if not 1 <= queries < slots <= 1024:
        raise ValueError("Require 1 <= query slots < HTTP slots <= 1024")
    return slots, queries


class Admission:
    def __init__(self, app: ASGIApp, bounds: tuple[int, int]) -> None:
        self.app = app
        self.slots, self.queries = bounds
        self.lock = Lock()
        self.active = 0
        self.asking = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in ("/healthz", "/internal/metrics"):
            await self.app(scope, receive, send)
            return
        query = scope["path"].rstrip("/") == "/api/v1/assistant/query" and scope["method"] == "POST"
        reason = ""
        with self.lock:
            if query and self.asking >= self.queries:
                reason = "QUERY_CAPACITY"
            elif self.active >= self.slots:
                reason = "HTTP_CAPACITY"
            else:
                self.active += 1
                self.asking += int(query)
        if reason:
            scope["atlas.capacity"] = reason
            await JSONResponse(
                {"status": "DENIED", "reason_code": reason},
                status_code=429,
                headers={"Retry-After": "1", "Cache-Control": "no-store"},
            )(scope, receive, send)
            return
        try:
            await self.app(scope, receive, send)
        finally:
            with self.lock:
                self.active -= 1
                self.asking -= int(query)
