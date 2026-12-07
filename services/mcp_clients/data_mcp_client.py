"""Typed client for the six authenticated atlas-data-mcp tools."""

import re
from typing import Any, ClassVar, Literal, Self, TypeVar

import httpx
from pydantic import Field, ValidationError, model_validator

from services.control_plane.schemas.contracts import (
    AssetType,
    ClearanceLevel,
    DomainSlug,
    FrozenContractModel,
    LineageNodeType,
    LineageSubgraph,
    MaskingStrategy,
    McpTargetAudience,
    NonBlankStr,
    Principal,
    RetryClass,
    SemanticMetricSpec,
    SqlDecisionOutcome,
)
from services.control_plane.services.lineage_service import LineageDirection
from services.data_mcp.executor import WarehouseQueryResult
from services.mcp_clients.transport import (
    InternalMcpTokenMinter,
    InternalToolClient,
    McpEndpointConfig,
    McpSecurityViolationError,
    effective_domains,
)

Domains = tuple[str, ...] | list[str] | None


class _Correlated(FrozenContractModel):
    trace_id: NonBlankStr
    mcp_session_id: NonBlankStr


class DataMcpScopeResponse(_Correlated):
    status: Literal["OK"]
    audience: Literal[McpTargetAudience.DATA_MCP]
    principal_id: NonBlankStr
    authorized_domains: tuple[DomainSlug, ...]
    clearance: ClearanceLevel


class _Reply(_Correlated):
    status: Literal["OK", "DENIED", "ERROR"]
    reason_code: NonBlankStr


class _CatalogReply(_Reply):
    payload_fields: ClassVar[tuple[str, ...]]

    @model_validator(mode="after")
    def _check_payload(self) -> Self:
        for name in self.payload_fields:
            if (getattr(self, name) is not None) != (self.status == "OK"):
                raise ValueError("inconsistent catalog response")
        return self


class _Column(FrozenContractModel):
    column_name: NonBlankStr
    data_type: NonBlankStr
    classification: ClearanceLevel
    masking_strategy: MaskingStrategy


class _Asset(FrozenContractModel):
    asset_id: NonBlankStr
    domain_id: DomainSlug
    asset_name: NonBlankStr
    asset_type: AssetType
    classification: ClearanceLevel
    schema_columns: tuple[_Column, ...]

    def check_scope(self, domains: tuple[str, ...], clearance: ClearanceLevel) -> None:
        if (
            self.domain_id not in domains
            or not clearance.allows(self.classification)
            or any(
                c.masking_strategy == MaskingStrategy.DROP_COLUMN
                or not clearance.allows(c.classification)
                for c in self.schema_columns
            )
        ):
            raise McpSecurityViolationError()


class _Binding(FrozenContractModel):
    derived_warehouse_table: NonBlankStr
    masking_pushed_down: Literal[True]

    @model_validator(mode="after")
    def _safe_relation(self) -> Self:
        if not re.fullmatch(
            r"(?!raw_restricted\.|information_schema\.|pg_)[a-z_][a-z_0-9]{0,62}\.(?!pg_)[a-z_][a-z_0-9]{0,62}",
            self.derived_warehouse_table,
        ):
            raise ValueError("invalid derived table")
        return self


class DataMcpAssetsResponse(_CatalogReply):
    payload_fields = ("assets",)
    assets: tuple[_Asset, ...] | None = None


class DataMcpAssetSchemaResponse(_CatalogReply):
    payload_fields = ("asset", "bindings")
    asset: _Asset | None = None
    bindings: tuple[_Binding, ...] | None = None


class DataMcpMetricDefinitionResponse(_CatalogReply):
    payload_fields = ("metric",)
    metric: SemanticMetricSpec | None = None


class DataMcpLineageResponse(_CatalogReply):
    payload_fields = ("lineage",)
    lineage: LineageSubgraph | None = None


class DataMcpSqlDecisionSummary(FrozenContractModel):
    decision_id: NonBlankStr
    outcome: SqlDecisionOutcome
    retry_class: RetryClass
    violated_rule_id: str | None
    applied_limit: int | None = Field(ge=1, le=10000)
    enforced_timeout_ms: int = Field(ge=100, le=5000)
    policy_digest: NonBlankStr
    compiled_sql: NonBlankStr | None = Field(
        default=None, max_length=131072, exclude_if=lambda value: value is None
    )

    @model_validator(mode="after")
    def _decision(self) -> Self:
        retries = {
            SqlDecisionOutcome.ALLOW: {RetryClass.NONE},
            SqlDecisionOutcome.TERMINAL_BLOCK: {RetryClass.TERMINAL_BLOCK},
            SqlDecisionOutcome.REPAIRABLE_REJECT: {
                RetryClass.SYNTAX_REPAIRABLE,
                RetryClass.SCHEMA_MISMATCH_REPAIRABLE,
            },
        }
        if self.retry_class not in retries[self.outcome] or (
            self.outcome == SqlDecisionOutcome.ALLOW and self.applied_limit is None
        ):
            raise ValueError("invalid SQL decision")
        return self


class DataMcpSqlExecutionResponse(_Reply):
    cache_status: Literal["HIT", "MISS", "BYPASSED"]
    decision: DataMcpSqlDecisionSummary | None
    result: WarehouseQueryResult | None

    @model_validator(mode="after")
    def _release(self) -> Self:
        # The engine also signals compiler refusals in the outer envelope. A
        # missing or contradictory summary must never turn one into a partial success.
        if self.reason_code in {"TERMINAL_BLOCK", "REPAIRABLE_REJECT"} and (
            self.status != "DENIED"
            or self.decision is None
            or self.decision.outcome.value != self.reason_code
        ):
            raise ValueError("inconsistent SQL refusal")
        if self.status == "OK":
            if (
                self.result is None
                or self.decision is None
                or self.decision.outcome != SqlDecisionOutcome.ALLOW
                or self.decision.applied_limit is None
                or self.result.row_count > self.decision.applied_limit
            ):
                raise ValueError("invalid SQL publication")
        elif (
            self.result is not None
            or self.cache_status != "BYPASSED"
            or (self.decision and self.decision.compiled_sql is not None)
        ):
            raise ValueError("unsuccessful SQL returned data")
        return self


_Response = TypeVar("_Response", bound=_Correlated)


class DataMcpClient(InternalToolClient):
    audience = McpTargetAudience.DATA_MCP
    tools = frozenset(
        {
            "inspect_authorized_scope",
            "list_authorized_assets",
            "describe_asset_schema",
            "get_metric_definition",
            "execute_governed_sql",
            "get_asset_lineage",
        }
    )

    def __init__(
        self,
        config: McpEndpointConfig,
        token_minter: InternalMcpTokenMinter,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        show_local_query_plan: bool = False,
    ) -> None:
        super().__init__(config, token_minter, transport=transport)
        self.show_local_query_plan = show_local_query_plan

    async def _call(
        self,
        model: type[_Response],
        principal: Principal,
        trace_id: str,
        tool: str,
        args: dict[str, Any],
        timeout: float | None = None,
    ) -> _Response:
        payload = await self._transport.call_tool(
            principal=principal,
            trace_id=trace_id,
            tool_name=tool,
            arguments=args,
            allowed_tools=self.tools,
            timeout_seconds=timeout,
        )
        if (
            payload.get("trace_id") != trace_id
            or payload.get("mcp_session_id") != f"mcp_{trace_id}"
        ):
            raise McpSecurityViolationError()
        try:
            return model.model_validate(payload)
        except (ValidationError, RecursionError):
            raise McpSecurityViolationError() from None

    async def inspect_authorized_scope(
        self, principal: Principal, trace_id: str
    ) -> DataMcpScopeResponse:
        response = await self._call(
            DataMcpScopeResponse, principal, trace_id, "inspect_authorized_scope", {}
        )
        if (
            response.principal_id != principal.principal_id
            or set(response.authorized_domains) != set(principal.authorized_domains)
            or response.clearance != principal.clearance
        ):
            raise McpSecurityViolationError()
        return response

    async def list_authorized_assets(
        self,
        principal: Principal,
        trace_id: str,
        *,
        requested_domains: Domains = None,
        query: str | None = None,
        limit: int = 20,
    ) -> DataMcpAssetsResponse:
        domains = effective_domains(principal, requested_domains)
        response = await self._call(
            DataMcpAssetsResponse,
            principal,
            trace_id,
            "list_authorized_assets",
            {"requested_domains": domains, "query": query, "limit": limit},
        )
        if response.assets is not None:
            if len(response.assets) > limit:
                raise McpSecurityViolationError()
            for asset in response.assets:
                asset.check_scope(domains, principal.clearance)
        return response

    async def describe_asset_schema(
        self, principal: Principal, trace_id: str, *, asset_id: str
    ) -> DataMcpAssetSchemaResponse:
        domains = effective_domains(principal, None)
        response = await self._call(
            DataMcpAssetSchemaResponse,
            principal,
            trace_id,
            "describe_asset_schema",
            {"asset_id": asset_id},
        )
        if response.asset is not None:
            response.asset.check_scope(domains, principal.clearance)
            if response.asset.asset_id != asset_id:
                raise McpSecurityViolationError()
        return response

    async def get_metric_definition(
        self, principal: Principal, trace_id: str, *, domain_id: str, metric_code: str
    ) -> DataMcpMetricDefinitionResponse:
        domains = effective_domains(principal, [domain_id])
        response = await self._call(
            DataMcpMetricDefinitionResponse,
            principal,
            trace_id,
            "get_metric_definition",
            {"domain_id": domain_id, "metric_code": metric_code},
        )
        metric = response.metric
        if metric is not None and (
            metric.domain_id not in domains
            or metric.metric_code != metric_code
            or not metric.is_active
            or not {"classification", "is_active"} <= metric.model_fields_set
            or not principal.clearance.allows(metric.classification)
        ):
            raise McpSecurityViolationError()
        return response

    async def execute_governed_sql(
        self,
        principal: Principal,
        trace_id: str,
        *,
        sql: str,
        requested_domains: Domains = None,
        bypass_cache: bool = False,
        timeout_seconds: float | None = None,
    ) -> DataMcpSqlExecutionResponse:
        domains = effective_domains(principal, requested_domains)
        response = await self._call(
            DataMcpSqlExecutionResponse,
            principal,
            trace_id,
            "execute_governed_sql",
            {"sql": sql, "requested_domains": domains, "bypass_cache": bypass_cache},
            timeout_seconds,
        )

        if (
            response.decision
            and response.decision.compiled_sql is not None
            and not self.show_local_query_plan
        ):
            raise McpSecurityViolationError()
        return response

    async def get_asset_lineage(
        self,
        principal: Principal,
        trace_id: str,
        *,
        asset_id: str,
        direction: LineageDirection = LineageDirection.BOTH,
        max_depth: int = 3,
        requested_domains: Domains = None,
    ) -> DataMcpLineageResponse:
        domains = effective_domains(principal, requested_domains)
        response = await self._call(
            DataMcpLineageResponse,
            principal,
            trace_id,
            "get_asset_lineage",
            {
                "asset_id": asset_id,
                "direction": direction,
                "max_depth": max_depth,
                "requested_domains": domains,
            },
        )
        graph = response.lineage
        if graph is None:
            return response
        hidden = {n.node_id for n in graph.nodes if n.is_redacted}
        names = {n.node_id for n in graph.nodes}
        if (
            graph.root_asset_id != asset_id
            or asset_id not in names - hidden
            or len(names) != len(graph.nodes)
        ):
            raise McpSecurityViolationError()
        for node in graph.nodes:
            if node.metadata or not {"classification", "is_redacted"} <= node.model_fields_set:
                raise McpSecurityViolationError()
            if node.is_redacted:
                if (
                    node.domain_id != "redacted"
                    or node.classification != ClearanceLevel.RESTRICTED
                    or node.display_name != f"Redacted {node.node_type.value}"
                    or not re.fullmatch(r"redacted_[0-9a-f]{16}", node.node_id)
                ):
                    raise McpSecurityViolationError()
            elif (
                node.domain_id not in domains
                or not principal.clearance.allows(node.classification)
                or (
                    node.node_type == LineageNodeType.RAW_SOURCE
                    and principal.clearance != ClearanceLevel.RESTRICTED
                )
            ):
                raise McpSecurityViolationError()
        # MCP always uses an RBAC projection, including for an admin principal.
        if any(edge.transformation_summary is not None for edge in graph.edges):
            raise McpSecurityViolationError()
        return response
