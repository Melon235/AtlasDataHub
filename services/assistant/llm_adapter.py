"""Opt-in synthesis against a pinned intranet IP; no credentials or environment proxies."""

import asyncio
import ipaddress
import json
import re
from html import unescape
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Literal, Self

import httpx
from pydantic import Field, model_validator

from services.assistant.state import AssistantExecutionOutput
from services.control_plane.schemas.contracts import FrozenContractModel, NonBlankStr
from services.mcp_clients.transport import McpProtocolError, _chunks, _parse, close_http_resource


class IntranetSynthesisError(Exception):
    pass


class IntranetOpenAiCompatibleConfig(FrozenContractModel):
    enabled: bool = False
    endpoint_url: str | None = None
    model: NonBlankStr = "local"
    allowed_hosts: tuple[str, ...] | None = None
    timeout_seconds: float = Field(default=5, gt=0, le=30)
    max_request_bytes: int = Field(default=524288, ge=1024, le=2097152)
    max_response_bytes: int = Field(default=65536, ge=512, le=262144)

    @model_validator(mode="after")
    def _validate_endpoint(self) -> Self:
        if self.endpoint_url is None and not self.enabled:
            return self
        raw = self.endpoint_url or ""
        if re.search(r"[\\\s\x00-\x1f\x7f@?#]", raw):
            raise ValueError("invalid intranet endpoint")
        url = httpx.URL(raw)
        if url.scheme not in ("http", "https") or url.userinfo:
            raise ValueError("invalid intranet endpoint")
        host = url.host
        ip = ipaddress.ip_address("127.0.0.1" if host == "localhost" else host)
        nets = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
        if not (ip.is_loopback or any(ip in ipaddress.ip_network(n) for n in nets)) or (
            self.allowed_hosts is not None and host not in self.allowed_hosts
        ):
            raise ValueError("intranet address is not allowed")
        object.__setattr__(self, "endpoint_url", str(url.copy_with(host=str(ip))))
        return self


class IntranetOpenAiCompatibleSynthesizer:
    mode: Literal["intranet"] = "intranet"

    def __init__(
        self,
        config: IntranetOpenAiCompatibleConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config, self.transport = config, transport

    async def synthesize(self, output: AssistantExecutionOutput) -> str:
        cfg = self.config
        if not cfg.enabled or not cfg.endpoint_url or output.blocked or output.status == "DENIED":
            raise IntranetSynthesisError("INTRANET_SYNTHESIS_UNAVAILABLE")
        body = {
            "model": cfg.model,
            "messages": [
                {
                    "role": "system",
                    "content": "Summarize the supplied local data in Chinese. Return JSON with answer_markdown and web_invoked=false. Only cite supplied local citation IDs.",
                },
                {"role": "user", "content": output.model_dump_json()},
            ],
        }
        encoded = json.dumps(
            body, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode()
        if len(encoded) > cfg.max_request_bytes:
            raise IntranetSynthesisError("INTRANET_SYNTHESIS_FAILED")
        try:
            async with asyncio.timeout(cfg.timeout_seconds):
                client = httpx.AsyncClient(
                    transport=self.transport,
                    trust_env=False,
                    follow_redirects=False,
                    cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=())),
                )
                try:
                    request = client.build_request(
                        "POST",
                        cfg.endpoint_url,
                        content=encoded,
                        headers={"Accept-Encoding": "identity", "Content-Type": "application/json"},
                    )
                    reply = await client.send(request, stream=True)
                    try:
                        if (
                            reply.status_code != 200
                            or reply.headers.get("content-encoding", "identity") != "identity"
                        ):
                            raise ValueError
                        buf = bytearray()
                        async for chunk in _chunks(reply, cfg.max_response_bytes):
                            buf.extend(chunk)
                    finally:
                        await close_http_resource(reply)
                finally:
                    await close_http_resource(client)
            obj = _parse(_parse(buf)["choices"][0]["message"]["content"])
            answer = obj["answer_markdown"]
            if obj["web_invoked"] is not False or not isinstance(answer, str) or not answer.strip():
                raise ValueError
            # Markdown renders character references and punctuation escapes. Validate
            # both representations so presentation cannot manufacture a new citation.
            allowed = {e.citation_id for e in output.rag_evidence}
            visible = re.sub(r"\\([^\w\s])", r"\1", unescape(answer))
            for form in (answer, visible):
                if re.search(r"WEB\s*#|://|www\.|!\[|<|\]\s*[:(]", form, re.I) or any(
                    c not in allowed for c in re.findall(r"[Ll]\s*+(?:#\s*+)?\d+", form)
                ):
                    raise ValueError
            return answer
        except (
            McpProtocolError,
            AttributeError,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            RecursionError,
            httpx.HTTPError,
            TimeoutError,
        ):
            raise IntranetSynthesisError("INTRANET_SYNTHESIS_FAILED") from None
