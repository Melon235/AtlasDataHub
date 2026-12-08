"""Explicit configuration and typed host interfaces for the local workbench."""

import ipaddress
from typing import Protocol

import httpx
from pydantic import Field, field_validator

from services.control_plane.schemas.contracts import (
    FrozenContractModel,
    McpTargetAudience,
    Principal,
)
from services.control_plane.services.shadow_swap_service import ShadowSwapRequest
from services.mcp_clients.transport import McpEndpointConfig
from services.orchestrator.masking import StagingQualityReport


class WorkbenchConfig(FrozenContractModel):
    control_port: int = Field(default=8100, ge=1, le=65535)
    data_port: int = Field(default=8101, ge=1, le=65535)
    rag_port: int = Field(default=8102, ge=1, le=65535)
    rag_mcp_url: str | None = None

    @field_validator("rag_mcp_url")
    @classmethod
    def _shared_endpoint(cls, value: str | None) -> str | None:
        if value is None:
            return None
        validated = McpEndpointConfig(endpoint_url=value, target_audience=McpTargetAudience.RAG_MCP)
        url = httpx.URL(validated.endpoint_url)
        if url.query or url.path.rstrip("/") != "/mcp":
            raise ValueError("invalid shared MCP endpoint")
        if url.host == "localhost":
            return str(url.copy_with(host="127.0.0.1"))
        try:
            ip = ipaddress.ip_address(url.host)
        except ValueError:
            if url.scheme != "https":
                raise ValueError("shared MCP requires TLS for named hosts") from None
        else:
            if (
                ip.is_unspecified
                or str(ip) in {"fd00:ec2::254", "168.63.129.16"}
                or ip.is_multicast
                or ip.is_link_local
                or isinstance(ip, ipaddress.IPv6Address)
                and ip.ipv4_mapped is not None
            ):
                raise ValueError("invalid shared MCP address")
            if url.scheme == "http" and not (
                ip.is_loopback
                or any(
                    ip in ipaddress.ip_network(n)
                    for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
                )
            ):
                raise ValueError("shared MCP requires TLS outside a private network")
        return value

    dagster_port: int | None = Field(default=3000, ge=1, le=65535)


class PreparedBatch(FrozenContractModel):
    report: StagingQualityReport
    swap_request: ShadowSwapRequest


class WorkbenchStagingController(Protocol):
    def prepare_staging_batch(
        self, domain_id: str, *, verified: bool, principal: Principal
    ) -> PreparedBatch: ...
