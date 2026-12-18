"""Runtime composition of the pure graph, control-plane audit and scoped MCP clients."""

import asyncio
import re
from collections.abc import Callable
from contextlib import AbstractContextManager
from hashlib import sha256
from typing import Any, Literal
from uuid import uuid4

from langsmith import tracing_context

from services.assistant.graph import build_assistant_graph
from services.assistant.llm_adapter import (
    IntranetSynthesisError,
    OpenAiCompatibleQueryPlanner,
    OpenAiCompatibleSynthesizer,
)
from services.assistant.metering import BillingSession, billing_scope
from services.assistant.planner import CatalogRoutingEntry, candidate_table, route_intent
from services.assistant.state import (
    AssistantExecutionOutput,
    AssistantGraphState,
    AssistantPlan,
    AssistantQueryRequest,
    AssistantQueryResponse,
    AssistantSqlPanel,
)
from services.assistant.synthesizer import (
    AnswerSynthesizer,
    DeterministicLocalSynthesizer,
    SynthesizedAnswer,
)
from services.control_plane.auth.jwt_auth import JwtAuthError
from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityConflictError,
    IdempotencyConflictError,
    MissingDomainEpochError,
    PersistenceError,
)
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AuditTraceRecord,
    ConflictSeverity,
    DocumentVersionConstraints,
    LineageSubgraph,
    Principal,
    RetryClass,
    SqlDecisionOutcome,
)
from services.control_plane.schemas.physical_names import collision_key
from services.control_plane.services.access import permanent_policies, temporary_policies
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.governance_service import (
    ConcurrencyRetryPolicy,
    _record,
    _trace,
)
from services.control_plane.services.quota import QuotaDenied
from services.data_mcp.policy_compiler import (
    PolicyCompilationContext,
    asset_policies,
    denied_asset_columns,
    metric_expression_permitted,
)
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.fanout import DualMcpFanOutCoordinator, DualMcpFanOutRequest
from services.mcp_clients.transport import (
    McpAuthenticationError,
    McpClientError,
    McpSecurityViolationError,
)

Factory = Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]]


class AssistantUnconfiguredError(Exception):
    pass


class _QueryTools:
    def __init__(
        self,
        coordinator: DualMcpFanOutCoordinator,
        data: DataMcpClient,
        factory: Factory,
        principal: Principal,
        req: AssistantQueryRequest,
        trace: str,
        planner: OpenAiCompatibleQueryPlanner | None = None,
        billing: BillingSession | None = None,
    ) -> None:
        self.fan, self.data, self.factory = coordinator, data, factory
        self.p, self.req, self.trace = principal, req, trace
        self.observed_block: Literal["TERMINAL_BLOCK", "SECURITY_BLOCKED"] | None = None
        self.planner = planner
        self.billing = billing
        self.model_catalog: list[dict[str, Any]] = []
        self.entries: tuple[CatalogRoutingEntry, ...] = ()
        self.model_assets: dict[str, str] = {}
        self.metric_expressions: dict[tuple[str, str], str] = {}
        self.preparation_error: str | None = None
        self.target_table: str | None = None
        self.repair_binding: AssetBindingSpec | None = None
        self.catalog_epochs: dict[str, int] = {}
        self.temporary: set[tuple[str, str]] = set()
        self.epochs: dict[str, int] | None = None

    def routing_catalog(self) -> tuple[CatalogRoutingEntry, ...]:
        try:
            domains = self.p.resolve_effective_domains(self.req.requested_domains)
        except ValueError:
            raise AuthorizationDeniedError from None
        with self.factory() as u:
            u.set_read_only()
            self.catalog_epochs = u.domains.get_domain_epochs(domains)
            active = tuple(d for d in domains if u.domains.get_by_id(d).is_active)
            if not active:
                raise AuthorizationDeniedError
            p = self.p
            temporary = temporary_policies(u, p, active)
            grants = [*permanent_policies(u, p, active), *temporary]
            self.temporary = {(g.domain_id, g.policy_id) for g in temporary}
            assets = {a.asset_id: a for a in u.data_assets.list_by_scope(active, p.clearance)}
            metrics = u.semantic_metrics.list_by_scope(active, p.clearance)
            names = {m.target_derived_table for m in metrics}
            if self.planner and not self.req.sql_override:
                names.update(
                    b.derived_warehouse_table
                    for b in u.asset_bindings.list_by_domains(active)
                    if b.asset_id in assets
                    and b.derived_warehouse_table
                    and b.derived_warehouse_table.startswith("derived.")
                )
            table = candidate_table(self.req.sql_override)
            if table:
                names.add(table)
            aliases = {n.removeprefix("derived.") for n in names if n.startswith("derived.")}
            aliases.update("derived." + n for n in names if "." not in n)
            bindings: dict[str, list[AssetBindingSpec]] = {}
            for b in (
                u.asset_bindings.find_by_derived_tables(sorted(names | aliases)) if names else ()
            ):
                if b.derived_warehouse_table:
                    bindings.setdefault(b.derived_warehouse_table, []).append(b)
            ctx = PolicyCompilationContext(
                trace_id=self.trace,
                principal=p,
                effective_domains=domains,
                domain_epochs=self.catalog_epochs,
                assets_by_id=assets,
                policies=tuple(grants),
                bindings_by_derived_table={k: tuple(v) for k, v in bindings.items()},
            )

            def authorized_binding(name: str) -> AssetBindingSpec | None:
                key = collision_key(name)
                short = key.removeprefix("derived.")
                spellings = (short, "derived." + short) if "." not in short else (key,)
                matches = [b for k in spellings for b in ctx.bindings_by_derived_table.get(k, ())]
                if len(matches) == 1:
                    owner = matches[0]
                    asset = assets.get(owner.asset_id)
                    schema = key.partition(".")[0]
                    if (
                        asset
                        and asset.domain_id == owner.domain_id
                        and owner.masking_pushed_down
                        and owner.derived_warehouse_table in spellings
                        and schema
                        not in {"raw_restricted", "staging_derived", "information_schema"}
                        and not schema.startswith("pg_")
                        and asset_policies(ctx, asset)
                    ):
                        return owner
                return None

            self.repair_binding = authorized_binding(table) if table else None
            entries = []
            for m in metrics:
                owner = authorized_binding(m.target_derived_table)
                if owner and owner.domain_id == m.domain_id and metric_expression_permitted(m, ctx):
                    self.metric_expressions[m.domain_id, m.metric_code] = m.sql_expression
                    entries.append(
                        CatalogRoutingEntry(
                            m.domain_id,
                            m.metric_code,
                            m.display_name,
                            m.target_derived_table,
                            owner.asset_id,
                            m.governing_document_id,
                        )
                    )
            self.entries = tuple(entries)
            if self.planner and not self.req.sql_override:
                for name in sorted(names):
                    if not re.fullmatch(r"derived\.[a-z_][a-z0-9_]*", name):
                        continue
                    owner = authorized_binding(name)
                    if owner is None:
                        continue
                    asset = assets[owner.asset_id]
                    denied = denied_asset_columns(p, asset, asset_policies(ctx, asset))
                    columns = [
                        c.column_name
                        for c in asset.schema_columns
                        if collision_key(c.column_name) not in denied
                        and c.column_name not in denied
                    ]
                    if columns:
                        self.model_assets[name] = owner.asset_id
                        self.model_catalog.append(
                            {
                                "table": name,
                                "domain": asset.domain_id,
                                "columns": columns,
                                "metrics": [
                                    {"metric_code": e.code, "name": e.title}
                                    for e in entries
                                    if e.table == name
                                ],
                            }
                        )
            return self.entries

    def grants_current(self, u: ControlPlaneUnitOfWork, domains: tuple[str, ...]) -> bool:
        return {(g.domain_id, g.policy_id) for g in temporary_policies(u, self.p, domains)} == {
            pair for pair in self.temporary if pair[0] in domains
        }

    def verify_dispatch(self, u: ControlPlaneUnitOfWork) -> None:
        if (
            not self.epochs
            or not self.grants_current(u, tuple(self.epochs))
            or u.domains.get_domain_epochs(tuple(self.epochs)) != self.epochs
        ):
            raise AuthorizationDeniedError

    async def check_epochs(self) -> None:
        def current() -> bool:
            if not self.epochs:
                return False
            with self.factory() as u:
                u.set_read_only()
                domains = tuple(self.epochs)
                return (
                    self.grants_current(u, domains)
                    and u.domains.get_domain_epochs(domains) == self.epochs
                    and all(u.domains.get_by_id(d).is_active for d in domains)
                )

        if not await asyncio.to_thread(current):
            raise AuthorizationDeniedError

    async def model_plan(self, plan: AssistantPlan) -> AssistantPlan:
        if not self.planner or self.req.sql_override or self.req.metric_code:
            return plan
        if plan.metric_code and not re.search(
            r"对比|比较|分组|按.+统计|跨表|同比|环比|compare|group by|join", self.req.question, re.I
        ):
            return plan
        catalog = [r for r in self.model_catalog if r["domain"] in plan.domains]
        if not catalog:
            return plan
        await self.check_epochs()
        try:
            with billing_scope(self.billing, self.p, self.trace, "PLAN", self.verify_dispatch):
                suggestion = await self.planner.plan(self.req.question, catalog)
        except IntranetSynthesisError:
            await self.check_epochs()
            narrowed = self.req.model_copy(update={"requested_domains": plan.domains})
            return route_intent(self.p, narrowed, self.entries)
        await self.check_epochs()
        sql = suggestion.candidate_sql
        table = candidate_table(sql)
        if table and "." not in table:
            table = "derived." + table
        asset = (
            self.model_assets.get(table)
            if table and any(r["table"] == table for r in catalog)
            else None
        )
        self.target_table = table if asset else None
        changes: dict[str, Any] = {
            "llm_planner_used": True,
            "sql": sql,
            "rag_query": suggestion.rag_query,
            "metric_code": None,
            "metric_domain_id": None,
            "governing_document_id": None,
            "asset_id": asset,
            "lineage_asset_id": self.req.include_lineage_asset_id,
        }
        if suggestion.metric_code is not None:
            matches = [
                e
                for e in self.entries
                if e.domain in plan.domains and e.code == suggestion.metric_code
            ]
            if len(matches) != 1 and not sql:
                return plan
            if len(matches) == 1:
                entry = matches[0]
                expr = self.metric_expressions[entry.domain, entry.code]
                # Only attribute a custom query to a metric when its registered
                # computation is known. Other candidates still enter the compiler.
                if sql is None or sql.strip().removesuffix(";").rstrip() in {
                    f"SELECT {expr} FROM {entry.table}",
                    f"SELECT {expr} AS value FROM {entry.table}",
                }:
                    changes.update(
                        metric_code=entry.code,
                        metric_domain_id=entry.domain,
                        asset_id=entry.asset_id,
                        governing_document_id=entry.document_id,
                    )
                    self.target_table = entry.table
        if not changes["lineage_asset_id"] and "血缘" in self.req.question:
            changes["lineage_asset_id"] = changes["asset_id"]
        return plan.model_copy(update=changes)

    async def prepare(self, plan: AssistantPlan) -> AssistantPlan:
        def catalog() -> str | None:
            with self.factory() as u:
                u.set_read_only()
                self.epochs = u.domains.get_domain_epochs(plan.domains)
                if any(self.catalog_epochs.get(d) != epoch for d, epoch in self.epochs.items()):
                    raise AuthorizationDeniedError
                if any(not u.domains.get_by_id(d).is_active for d in plan.domains):
                    raise AuthorizationDeniedError
                if candidate_table(plan.sql):
                    binding = self.repair_binding
                    if binding and binding.domain_id in plan.domains:
                        self.target_table = binding.derived_warehouse_table
                        return binding.asset_id
                    return None
                return plan.asset_id

        asset = await asyncio.to_thread(catalog)
        self.p = self.p.model_copy(update={"authorized_domains": plan.domains})
        plan = await self.model_plan(plan)
        asset = plan.asset_id if plan.llm_planner_used else asset
        sql = plan.sql
        if not sql and plan.metric_code and plan.metric_domain_id:
            # The data service authorizes the metric expression, including its referenced columns.
            try:
                reply = await self.data.get_metric_definition(
                    self.p,
                    self.trace,
                    domain_id=plan.metric_domain_id,
                    metric_code=plan.metric_code,
                )
            except (McpSecurityViolationError, McpAuthenticationError):
                raise
            except McpClientError as exc:
                self.preparation_error = exc.reason_code
                reply = None
            if reply and reply.status == "DENIED":
                raise AuthorizationDeniedError
            if reply and reply.status == "ERROR":
                self.preparation_error = reply.reason_code
            if reply and reply.metric:
                self.target_table = reply.metric.target_derived_table
                sql = f"SELECT {reply.metric.sql_expression} AS value FROM {reply.metric.target_derived_table}"
        return plan.model_copy(update={"sql": sql, "asset_id": asset})

    async def execute(self, plan: AssistantPlan, attempt: int) -> AssistantExecutionOutput:
        # SQL decisions and the final assistant record need distinct append-only audit keys.
        sql_trace = f"{sha256(self.trace.encode()).hexdigest()[:24]}_sql{attempt}_{uuid4().hex}"
        result = await self.fan.execute(
            self.p,
            self.trace,
            DualMcpFanOutRequest(
                sql=plan.sql,
                metric_code=plan.metric_code,
                metric_domain_id=plan.metric_domain_id if plan.metric_code else None,
                requested_domains=plan.domains,
                rag_query=plan.rag_query,
                document_version_constraints=DocumentVersionConstraints(
                    document_id=plan.governing_document_id
                )
                if plan.governing_document_id
                else None,
                max_evidence=self.req.max_evidence,
                bypass_cache=self.req.bypass_cache,
            ),
            sql_trace_id=sql_trace,
        )
        if result.overall_status in ("TERMINAL_BLOCK", "SECURITY_BLOCKED"):
            self.observed_block = result.overall_status
            return AssistantExecutionOutput(
                status=result.overall_status, sibling_cancelled=result.sibling_cancelled
            ).sealed()
        reply = result.sql_response
        if plan.sql and (reply is None or reply.decision is None):
            # Without an authoritative decision, a failed SQL audit or transport
            # may have obscured a terminal block. Withhold all sibling payloads.
            self.observed_block = "SECURITY_BLOCKED"
            return AssistantExecutionOutput(status="SECURITY_BLOCKED").sealed()
        metric = result.metric_response.metric if result.metric_response else None
        panel = None
        if reply:
            d, rows = reply.decision, reply.result
            panel = AssistantSqlPanel(
                submitted_sql=self.req.sql_override or plan.sql,
                rewritten_sql=plan.sql if attempt > 1 else None,
                compiled_sql=d.compiled_sql if d and reply.status == "OK" else None,
                target_table=self.target_table
                if d and d.outcome == SqlDecisionOutcome.ALLOW
                else None,
                decision_outcome=d.outcome if d else None,
                retry_class=d.retry_class if d else RetryClass.NONE,
                reason_code=reply.reason_code,
                columns=rows.columns if rows else (),
                rows=rows.rows if rows else (),
                row_count=rows.row_count if rows else 0,
                truncated=bool(rows and rows.truncated_by_bytes),
                cache_hit=reply.cache_status == "HIT",
                applied_limit=d.applied_limit if d else None,
            )
        status = result.overall_status
        if self.preparation_error:
            status = (
                "PARTIAL_OK"
                if metric or result.rag_response and result.rag_response.evidence_items
                else "DEGRADED"
            )
        return AssistantExecutionOutput(
            status=status,
            sql_panel=panel,
            metric_definition=metric,
            rag_evidence=result.rag_response.evidence_items if result.rag_response else (),
            conflict_alerts=result.conflict_alerts,
            max_conflict_severity=result.max_conflict_severity,
            boundary_notice=self.preparation_error
            or result.boundary_notice
            or result.data_error_reason
            or result.rag_error_reason,
        )

    async def schema(self, plan: AssistantPlan) -> tuple[str, tuple[str, ...]] | None:
        if not plan.asset_id:
            return None
        response = await self.data.describe_asset_schema(self.p, self.trace, asset_id=plan.asset_id)
        if response.asset and response.bindings and len(response.bindings) == 1:
            return response.bindings[0].derived_warehouse_table, tuple(
                c.column_name for c in response.asset.schema_columns
            )
        return None

    async def lineage(self, asset_id: str) -> LineageSubgraph:
        response = await self.data.get_asset_lineage(
            self.p, self.trace, asset_id=asset_id, max_depth=4
        )
        if response.lineage is None:
            if response.status == "DENIED":
                raise AuthorizationDeniedError
            raise McpClientError
        return response.lineage


class _GuardedIntranetSynthesizer:
    def __init__(self, port: _QueryTools, delegate: AnswerSynthesizer) -> None:
        self.port, self.delegate = port, delegate

    @property
    def mode(self) -> Literal["local", "intranet", "api"]:
        return self.delegate.mode

    async def synthesize(self, output: AssistantExecutionOutput) -> str | SynthesizedAnswer:
        await self.port.check_epochs()
        try:
            with billing_scope(
                self.port.billing, self.port.p, self.port.trace, "ANSWER", self.port.verify_dispatch
            ):
                if isinstance(self.delegate, OpenAiCompatibleSynthesizer):
                    return await self.delegate.synthesize(output, question=self.port.req.question)
                return await self.delegate.synthesize(output)
        finally:
            await self.port.check_epochs()


class AssistantOrchestrationService:
    def __init__(
        self,
        coordinator: DualMcpFanOutCoordinator,
        data_client: DataMcpClient,
        uow_factory: Factory,
        synthesizer: AnswerSynthesizer | None = None,
        planner: OpenAiCompatibleQueryPlanner | None = None,
    ) -> None:
        self.coordinator, self.data, self.factory = coordinator, data_client, uow_factory
        self.planner = planner
        self.synthesizer = synthesizer or DeterministicLocalSynthesizer()

    async def query(
        self,
        principal: Principal,
        request: AssistantQueryRequest,
        trace_id: str | None = None,
        *,
        billing: BillingSession | None = None,
    ) -> AssistantQueryResponse:
        trace = _trace(trace_id)
        p = principal.model_copy(
            update={"clearance": principal.clearance.cap_at(request.requested_max_clearance)}
        )
        port = _QueryTools(
            self.coordinator,
            self.data,
            self.factory,
            p,
            request,
            trace.correlation_id,
            self.planner,
            billing,
        )
        state: AssistantGraphState = {
            "principal": p.model_dump(mode="json"),
            "trace_id": trace.correlation_id,
            "request": request.model_dump(mode="json"),
        }
        scopes: tuple[str, ...] = ()
        latest: dict[str, Any] = dict(state)
        try:
            # Tenant data stays local even when the host enables LangSmith globally.
            with tracing_context(enabled=False):
                synthesizer = (
                    _GuardedIntranetSynthesizer(port, self.synthesizer)
                    if self.synthesizer.mode in ("intranet", "api")
                    else self.synthesizer
                )
                catalog = await asyncio.to_thread(port.routing_catalog)
                async for frame in build_assistant_graph(
                    port, synthesizer, catalog, model_planning=self.planner is not None
                ).astream(state, stream_mode="values"):
                    latest = frame
            response = AssistantQueryResponse.model_validate(latest["response"])

        except asyncio.CancelledError:
            blocked_status = port.observed_block
            cancelled_record = _record(
                principal, "assistant_query", trace, tuple(port.epochs or ())
            ).model_copy(
                update={
                    "status_code": blocked_status or "CANCELLED",
                    "retry_class": RetryClass.TERMINAL_BLOCK if blocked_status else RetryClass.NONE,
                    "sql_decision_outcome": SqlDecisionOutcome.TERMINAL_BLOCK
                    if blocked_status == "TERMINAL_BLOCK"
                    else None,
                }
            )
            await self._append_closed(cancelled_record)
            raise
        except IdempotencyConflictError:
            # The in-flight owner may still need to append its result under the original trace.
            duplicate = _trace(
                f"{sha256(trace.correlation_id.encode()).hexdigest()[:24]}_duplicate_{uuid4().hex}"
            )
            await self._append(
                _record(
                    principal, "assistant_query", duplicate, tuple(port.epochs or ())
                ).model_copy(update={"status_code": "IDEMPOTENCY_CONFLICT"})
            )
            raise
        except (QuotaDenied, JwtAuthError) as admission:
            code = (
                "AI_" + admission.code if isinstance(admission, QuotaDenied) else "SESSION_INVALID"
            )
            await self._append(
                _record(principal, "assistant_query", trace, tuple(port.epochs or ())).model_copy(
                    update={"status_code": code}
                )
            )
            raise
        except (ScopeValidationError, PersistenceError) as exc:
            code = (
                "INVALID_SCOPE"
                if isinstance(exc, ScopeValidationError)
                else "INFRASTRUCTURE_OR_EPOCH_FAILURE"
                if isinstance(exc, MissingDomainEpochError)
                else "PERSISTENCE_FAILURE"
            )
            await self._append(
                _record(principal, "assistant_query", trace, ()).model_copy(
                    update={"status_code": code}
                )
            )
            raise
        except (AuthorizationDeniedError, McpClientError, IntranetSynthesisError) as exc:
            blocked = isinstance(exc, McpSecurityViolationError)
            denied = isinstance(exc, (AuthorizationDeniedError, McpAuthenticationError))
            response = AssistantQueryResponse(
                trace_id=trace.correlation_id,
                mcp_session_id=trace.mcp_session_id,
                status="SECURITY_BLOCKED" if blocked else "DENIED" if denied else "DEGRADED",
                boundary_notice="LLM_SYNTHESIS_UNAVAILABLE"
                if isinstance(exc, IntranetSynthesisError) and self.synthesizer.mode == "api"
                else None,
                llm_planner_used=not (blocked or denied)
                and bool(latest.get("plan", {}).get("llm_planner_used")),
                graph_trace=(
                    *latest.get("graph_trace", []),
                    "emit_terminal_block" if blocked else "request_failed",
                ),
                answer_markdown="请求未获授权。" if denied or blocked else "本地服务暂时不可用。",
                synthesizer_mode="local",
                attempts=latest.get("attempts", 0),
                retry_budget=0,
            )

        if "plan" in latest:
            scopes = AssistantPlan.model_validate(latest["plan"]).domains

        panel = response.sql_panel
        record = _record(principal, "assistant_query", trace, scopes).model_copy(
            update={
                "requested_domains": request.requested_domains
                if request.requested_domains is not None
                else principal.authorized_domains,
                "status_code": response.status,
                "retry_class": RetryClass.TERMINAL_BLOCK
                if response.blocked
                else panel.retry_class
                if panel
                else RetryClass.NONE,
                "sql_decision_outcome": SqlDecisionOutcome.TERMINAL_BLOCK
                if response.status == "TERMINAL_BLOCK"
                else panel.decision_outcome
                if panel
                else None,
                "local_citation_ids": tuple(e.citation_id for e in response.rag_evidence),
                "rag_revision_ids": tuple(
                    dict.fromkeys(e.revision_id for e in response.rag_evidence)
                ),
                "conflict_severity": response.max_conflict_severity,
            }
        )
        epochs = port.epochs if not response.blocked and response.status != "DENIED" else None
        if response.blocked:
            await self._append_closed(record)
            return response
        if await self._append(record, expected_epochs=epochs, access=port):
            return response
        return AssistantQueryResponse(
            trace_id=trace.correlation_id,
            mcp_session_id=trace.mcp_session_id,
            status="DENIED",
            boundary_notice="STALE_AUTHORIZATION_EPOCH",
            attempts=response.attempts,
            retry_budget=0,
            synthesizer_mode="local",
            answer_markdown="权限在问数过程中已更新。",
            graph_trace=(*response.graph_trace, "publication_denied"),
        )

    async def _append_closed(self, record: AuditTraceRecord) -> None:
        async def persist() -> None:
            try:
                await self._append(record)
            except ConcurrentWriteConflictError:
                raise
            except EntityConflictError:
                # Preserve the initial immutable event and independently retain the
                # rejected invocation without revealing the other owner's identity.
                fallback = _trace(
                    f"{sha256(record.trace_id.encode()).hexdigest()[:24]}_closed_{uuid4().hex}"
                )
                await self._append(
                    record.model_copy(
                        update={
                            "trace_id": fallback.correlation_id,
                            "mcp_session_id": fallback.mcp_session_id,
                        }
                    )
                )
                raise

        task = asyncio.create_task(persist())
        interrupted = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                interrupted = True
        task.result()
        if interrupted:
            raise asyncio.CancelledError

    async def record_denied_scope(
        self, principal: Principal, trace_id: str | None, requested_domains: tuple[str, ...]
    ) -> None:
        record = _record(principal, "assistant_query", _trace(trace_id), ()).model_copy(
            update={"requested_domains": requested_domains, "status_code": "DENIED"}
        )
        await self._append(record)

    async def _append(
        self,
        record: AuditTraceRecord,
        *,
        expected_epochs: dict[str, int] | None = None,
        access: _QueryTools | None = None,
    ) -> bool:
        def audit() -> bool:
            with self.factory() as u:
                publish = True
                if expected_epochs is not None:
                    try:
                        publish = u.domains.active_epochs_for_publication(
                            tuple(expected_epochs)
                        ) == expected_epochs and (
                            access is None or access.grants_current(u, tuple(expected_epochs))
                        )
                    except (MissingDomainEpochError, AuthorizationDeniedError):
                        publish = False
                audit_record = (
                    record
                    if publish
                    else record.model_copy(
                        update={
                            "status_code": "DENIED",
                            "local_citation_ids": (),
                            "rag_revision_ids": (),
                            "conflict_severity": ConflictSeverity.NONE,
                            "sql_decision_outcome": None,
                            "retry_class": RetryClass.NONE,
                        }
                    )
                )
                u.audit_traces.append(audit_record)
                u.commit()
                return publish

        policy = ConcurrencyRetryPolicy()
        for attempt in range(policy.max_attempts):
            try:
                return await asyncio.to_thread(audit)
            except ConcurrentWriteConflictError:
                if attempt + 1 == policy.max_attempts:
                    raise
                await asyncio.sleep(
                    min(policy.max_delay_seconds, policy.base_delay_seconds * 2**attempt)
                )
        raise AssertionError("invalid retry policy")
