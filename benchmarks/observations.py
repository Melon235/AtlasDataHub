"""Public measurements. Never retain response bodies, tokens or source material."""

import json
import math
import re
from collections.abc import Mapping, Sequence
from contextvars import ContextVar
from functools import cache

import httpx

from services.control_plane.auth.jwt_auth import JwtAuthService
from services.mcp_clients.transport import McpEndpointConfig, _chunks, close_http_resource
from services.workbench.enterprise_catalog import MARKERS

expected_mcp_caller: ContextVar[str | None] = ContextVar("expected_mcp_caller", default=None)


class GateFailure(RuntimeError):
    """Only fixed check identifiers may be published."""


def require(ok: object, code: str) -> None:
    if not ok:
        raise GateFailure(code)


@cache
def permitted(account: str) -> frozenset[str]:
    # Keep the acceptance oracle independent from the manifest and its ACL generator.
    if account in ("alice.east", "alice.west"):
        region = account.split(".")[1]
        return frozenset(("CNRY_SALES_SHARED_C32D", MARKERS[region]))
    domain = {"bob.finance": "finance", "carol.hr": "hr"}.get(account)

    def domain_markers(domain: str) -> set[str]:
        return {MARKERS[domain]} | {
            f"CNRY_{domain.upper()}_{clearance}_436E"
            for clearance in ("PUBLIC_INTERNAL", "INTERNAL", "CONFIDENTIAL")
        }

    if domain is not None:
        return frozenset(domain_markers(domain))
    if account != "admin.gov":
        return frozenset()
    allowed = set(MARKERS.values()) | {
        "CNRY_HR_RESTR_31FB",
        "CNRY_SC_PUBLIC_401D",
        "CNRY_SALES_SHARED_C32D",
    }
    for domain in ("finance", "hr", "supply_chain", "risk_compliance"):
        allowed.update(domain_markers(domain))
    allowed.update(
        f"CNRY_{d}_RESTR_81F9"
        for d in ("SALES", "FINANCE", "HR", "SUPPLY_CHAIN", "RISK_COMPLIANCE")
    )
    return frozenset(allowed)


def check_canaries(account: str, body: object) -> None:
    allowed = permitted(account)
    stack = [body]
    while stack:
        item = stack.pop()
        if isinstance(item, Mapping):
            stack.extend(item.keys())
            stack.extend(item.values())
        elif isinstance(item, (list, tuple, set, frozenset)):
            stack.extend(item)
        elif isinstance(item, (bytes, bytearray, memoryview)):
            stack.append(bytes(item).decode("latin-1"))
        elif isinstance(item, str):
            for marker in re.findall(r"CNRY_[A-Z0-9_]+", item, re.ASCII | re.IGNORECASE):
                require(marker.upper() in allowed, "CANARY_SCOPE_VIOLATION")


def check_response(account: str, response: httpx.Response) -> None:
    check_canaries(account, (response.headers.raw, response.content))
    mime = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if mime == "application/json":
        check_canaries(account, response.json())
    elif mime == "text/event-stream":
        data: list[str] = []
        for line in [*response.text.splitlines(), ""]:
            if line.startswith("data:"):
                data.append(line[5:].removeprefix(" "))
            elif not line and data:
                try:
                    frame = json.loads("\n".join(data))
                except ValueError:
                    pass  # Raw bytes were scanned; the protocol parser owns malformed frames.
                else:
                    check_canaries(account, frame)
                data.clear()


class MeasuredMcpTransport(httpx.AsyncHTTPTransport):
    """Observe the bounded HTTP envelope before the MCP client selects a response frame."""

    def __init__(self, auth: JwtAuthService, config: McpEndpointConfig) -> None:
        super().__init__(trust_env=False)
        self.auth = auth
        self.config = config

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        ctx = self.auth.verify_internal_mcp_token(
            request.headers.get("authorization"), expected_audience=self.config.target_audience
        )
        expected = expected_mcp_caller.get()
        require(expected is None or expected == ctx.principal.principal_id, "CONTEXT_MISMATCH")
        response = await super().handle_async_request(request)
        try:
            data = bytearray()
            async for chunk in _chunks(response, self.config.max_response_bytes):
                data.extend(chunk)
            buffered = httpx.Response(
                response.status_code, headers=response.headers, content=bytes(data)
            )
            check_response(ctx.principal.principal_id, buffered)
            return buffered
        finally:
            await close_http_resource(response)


def quantiles(samples: Sequence[float]) -> dict[str, float]:
    require(len(samples), "MISSING_SAMPLES")
    ordered = sorted(samples)
    return {
        f"p{p}_ms": round(ordered[math.ceil(len(ordered) * p / 100) - 1], 3) for p in (50, 95, 99)
    }
