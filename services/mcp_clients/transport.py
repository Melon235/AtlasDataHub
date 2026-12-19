"""Bounded, correlation-checked Streamable HTTP for stateless internal MCP tools."""

import asyncio
import itertools
import json
import re
from collections.abc import AsyncIterator, Mapping
from http.cookiejar import CookieJar, DefaultCookiePolicy
from types import TracebackType
from typing import Any, ClassVar, Literal, Protocol, Self

import httpx
from pydantic import Field, model_validator

from services.control_plane.auth.jwt_auth import InternalMcpAudienceLiteral, InternalMcpTokenBundle
from services.control_plane.schemas.contracts import (
    FrozenContractModel,
    McpTargetAudience,
    McpTraceCorrelation,
    NonBlankStr,
    Principal,
    StrictFloat,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.instrumentation import measure


class McpEndpointConfig(FrozenContractModel):
    endpoint_url: NonBlankStr
    target_audience: InternalMcpAudienceLiteral
    timeout_seconds: StrictFloat = Field(default=5.0, gt=0, le=30)
    token_ttl_seconds: int = Field(default=60, ge=5, le=300, strict=True)
    max_response_bytes: int = Field(default=524288, ge=1024, le=2097152, strict=True)
    allowed_hosts: tuple[NonBlankStr, ...] | None = None

    @model_validator(mode="after")
    def _endpoint(self) -> Self:
        raw = self.endpoint_url
        if re.search(r"[\s\x00-\x1f\x7f-\x9f#\\]", raw):
            raise ValueError("invalid MCP endpoint")
        try:
            url = httpx.URL(raw)
        except httpx.InvalidURL:
            raise ValueError("invalid MCP endpoint") from None
        authority = re.match(r"^https?://([^/?#]+)", raw, re.IGNORECASE)
        if (
            not authority
            or "@" in authority[1]
            or url.userinfo
            or not url.host
            or url.scheme not in {"http", "https"}
        ):
            raise ValueError("invalid MCP endpoint")
        if self.allowed_hosts is not None and url.host.lower() not in {
            host.lower() for host in self.allowed_hosts
        }:
            raise ValueError("MCP host outside allowlist")
        return self


class McpClientError(RuntimeError):
    reason_code: str = "MCP_CLIENT_ERROR"

    def __init__(self) -> None:
        super().__init__(self.reason_code)


class McpAuthenticationError(McpClientError):
    def __init__(self, reason_code: Literal["UNAUTHENTICATED", "AUTHORIZATION_DENIED"]) -> None:
        self.reason_code = reason_code
        super().__init__()


class McpTimeoutError(McpClientError):
    reason_code = "MCP_TIMEOUT"


class McpTransportError(McpClientError):
    reason_code = "MCP_TRANSPORT_FAILURE"


class McpProtocolError(McpClientError):
    reason_code = "MCP_PROTOCOL_ERROR"


class McpSecurityViolationError(McpClientError):
    reason_code = "MCP_SECURITY_VIOLATION"


class InternalMcpTokenMinter(Protocol):
    def mint_internal_mcp_token(
        self,
        *,
        principal: Principal,
        target_audience: InternalMcpAudienceLiteral,
        trace_id: str,
        ttl_seconds: int | None = None,
    ) -> InternalMcpTokenBundle: ...


def effective_domains(
    principal: Principal, requested: list[str] | tuple[str, ...] | None
) -> tuple[str, ...]:
    try:
        return principal.resolve_effective_domains(requested)
    except ValueError:
        raise AuthorizationDeniedError() from None


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise McpProtocolError()
    return obj


def _parse(data: str | bytes | bytearray) -> dict[str, Any]:
    try:
        value = json.loads(
            data if isinstance(data, str) else data.decode("utf-8"), object_pairs_hook=_object
        )
        # json.loads accepts non-finite numbers, including overflowing exponents.
        json.dumps(value, allow_nan=False)
    except (ValueError, RecursionError):
        raise McpProtocolError() from None
    if not isinstance(value, dict):
        raise McpProtocolError()
    return value


def _result(frame: dict[str, Any], request_id: int) -> dict[str, Any]:
    result = frame.get("result")
    if (
        frame.get("jsonrpc") != "2.0"
        or type(frame.get("id")) is not int
        or frame["id"] != request_id
        or "error" in frame
        or "method" in frame
        or not isinstance(result, dict)
        or result.get("isError") is not False
    ):
        raise McpProtocolError()
    structured = result.get("structuredContent")
    if "structuredContent" in result and not isinstance(structured, dict):
        raise McpProtocolError()
    content = result.get("content", [])
    if not isinstance(content, list):
        raise McpProtocolError()
    if not content and isinstance(structured, dict):
        return structured
    if (
        len(content) != 1
        or not isinstance(content[0], dict)
        or content[0].get("type") != "text"
        or not isinstance(content[0].get("text"), str)
    ):
        raise McpProtocolError()
    payload = _parse(content[0]["text"])
    if structured is not None and json.dumps(payload, sort_keys=True) != json.dumps(
        structured, sort_keys=True
    ):
        raise McpProtocolError()
    return payload


async def _chunks(response: httpx.Response, limit: int) -> AsyncIterator[bytes]:
    # Request identity encoding and reject compressed responses before decoding.
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise McpProtocolError()
    if response.is_stream_consumed:
        if len(response.content) > limit:
            raise McpProtocolError()
        yield response.content
        return
    if not isinstance(response.stream, httpx.AsyncByteStream):
        raise McpProtocolError()
    # Identity encoding has already been enforced. Own the EOF close as well as
    # early exits: aiter_bytes otherwise starts its own interruptible close.
    size = 0
    async for chunk in response.stream:
        size += len(chunk)
        if size > limit:
            raise McpProtocolError()
        yield chunk


async def close_http_resource(response: httpx.Response | httpx.AsyncClient) -> None:
    if response.is_closed:
        return
    close = asyncio.create_task(response.aclose())
    interrupted = False
    while not close.done():
        try:
            await asyncio.shield(close)
        except asyncio.CancelledError:
            interrupted = True
    close.result()
    if interrupted:
        raise asyncio.CancelledError


async def _read(response: httpx.Response, request_id: int, limit: int) -> dict[str, Any]:
    kind = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    if kind == "application/json":
        body = bytearray()
        async for chunk in _chunks(response, limit):
            body.extend(chunk)
        return _result(_parse(body), request_id)
    if kind != "text/event-stream":
        raise McpProtocolError()
    # Consume complete SSE events across arbitrary HTTP chunks. A matching result
    # ends the call even when the peer keeps the stream open for other events.
    line = bytearray()
    data: list[bytes] = []
    cr = False
    first_line = True
    async for chunk in _chunks(response, limit):
        for char in chunk:
            if cr and char == 10:
                cr = False
                continue
            cr = char == 13
            if char not in (10, 13):
                line.append(char)
                continue
            if first_line:
                line = line.removeprefix(b"\xef\xbb\xbf")
                first_line = False
            if line == b"data" or line.startswith(b"data:"):
                data.append(bytes(line[5:]).removeprefix(b" "))
            elif not line and data:
                event = b"\n".join(data)
                data.clear()
                # MCP may send an empty priming event before the tool response.
                if event:
                    frame = _parse(event)
                    if frame.get("jsonrpc") != "2.0":
                        raise McpProtocolError()
                    if frame.get("id") == request_id:
                        return _result(frame, request_id)
            line.clear()
    raise McpProtocolError()


class StreamableHttpMcpTransport:
    def __init__(
        self,
        config: McpEndpointConfig,
        token_minter: InternalMcpTokenMinter,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._minter = token_minter
        self._ids = itertools.count(1)
        self._client = httpx.AsyncClient(
            transport=transport,
            follow_redirects=False,
            trust_env=False,
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=())),
        )

    async def __aenter__(self) -> Self:
        await self._client.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    async def call_tool(
        self,
        *,
        principal: Principal,
        trace_id: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        allowed_tools: frozenset[str],
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        if tool_name not in allowed_tools:
            raise McpSecurityViolationError()
        correlation = McpTraceCorrelation.from_trace_id(trace_id)
        config = self.config
        timeout = config.timeout_seconds if timeout_seconds is None else timeout_seconds
        if not 0 < timeout <= 30:
            raise ValueError("invalid MCP timeout")
        bundle = self._minter.mint_internal_mcp_token(
            principal=principal,
            target_audience=config.target_audience,
            trace_id=trace_id,
            ttl_seconds=config.token_ttl_seconds,
        )
        if (
            bundle.target_audience != config.target_audience
            or bundle.trace_id != trace_id
            or bundle.mcp_session_id != correlation.mcp_session_id
            or not 0 < bundle.expires_in <= config.token_ttl_seconds
        ):
            raise McpSecurityViolationError()
        request_id = next(self._ids)
        request = self._client.build_request(
            "POST",
            config.endpoint_url,
            timeout=timeout,
            headers={
                "Authorization": f"Bearer {bundle.access_token}",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
                "Mcp-Session-Id": correlation.mcp_session_id,
                "Accept-Encoding": "identity",
            },
            json={
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": dict(arguments)},
            },
        )
        # A pooled transport can serve different principals. Never forward peer cookies.
        request.headers.pop("cookie", None)
        with measure(
            "mcp.data" if config.target_audience == McpTargetAudience.DATA_MCP else "mcp.documents"
        ):
            try:
                async with asyncio.timeout(timeout):
                    response = await self._client.send(request, stream=True)
                    try:
                        if response.status_code in (401, 403):
                            raise McpAuthenticationError(
                                "UNAUTHENTICATED"
                                if response.status_code == 401
                                else "AUTHORIZATION_DENIED"
                            )
                        if response.status_code != 200:
                            raise McpTransportError()
                        return await _read(response, request_id, config.max_response_bytes)
                    finally:
                        await close_http_resource(response)
            except (httpx.TimeoutException, TimeoutError):
                raise McpTimeoutError() from None
            except httpx.RequestError:
                raise McpTransportError() from None


class InternalToolClient:
    audience: ClassVar[InternalMcpAudienceLiteral]
    tools: ClassVar[frozenset[str]]

    def __init__(
        self,
        config: McpEndpointConfig,
        token_minter: InternalMcpTokenMinter,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if config.target_audience != self.audience:
            raise ValueError("incorrect MCP audience")
        self._transport = StreamableHttpMcpTransport(config, token_minter, transport=transport)

    async def __aenter__(self) -> Self:
        await self._transport.__aenter__()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._transport.aclose()
