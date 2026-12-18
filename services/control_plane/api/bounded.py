from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import HTTPException, Request, Response
from fastapi.routing import APIRoute
from starlette.concurrency import run_in_threadpool
from starlette.types import Message


class BoundedBodyRoute(APIRoute):
    """Run the endpoint access check before consuming a bounded request body."""

    wire_limit = 256 * 1024
    overflow_reason = "ASSISTANT_BODY_TOO_LARGE"

    def authorize_body(self, req: Request) -> None:
        raise NotImplementedError

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handle = super().get_route_handler()

        async def guarded(req: Request) -> Response:
            # FastAPI normally buffers and parses the body before running dependencies.
            await run_in_threadpool(self.authorize_body, req)
            length = req.headers.get("content-length")
            if length is not None and (
                not length.isascii()
                or not length.isdecimal()
                or len(length) > 19
                or int(length) > self.wire_limit
            ):
                raise HTTPException(413, self.overflow_reason)
            remaining = self.wire_limit

            async def receive() -> Message:
                nonlocal remaining
                message = await req.receive()
                remaining -= len(message.get("body", b""))
                if remaining < 0:
                    raise HTTPException(413, self.overflow_reason)
                return message

            return await handle(Request(req.scope, receive=receive))

        return guarded
