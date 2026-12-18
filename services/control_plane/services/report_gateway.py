"""External reads occur outside control transactions and reuse the existing typed MCP clients."""

from collections.abc import Callable
from uuid import uuid4

from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.schemas.contracts import (
    ConflictSeverity,
    DocumentVersionConstraints,
    Principal,
    RetryClass,
    SemanticMetricSpec,
)
from services.control_plane.schemas.reports import EvidenceStamp, ReviewEvidence, Totals
from services.control_plane.services.conflict_detector import (
    confirms_metric_formula,
    evaluate_metric_evidence,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.report_sources import Authorization, StaleReport, read_totals
from services.control_plane.services.transactions import identity
from services.mcp_clients.atlasrag_client import AtlasRagMcpClient
from services.mcp_clients.data_mcp_client import DataMcpClient
from services.mcp_clients.transport import (
    McpAuthenticationError,
    McpClientError,
    McpSecurityViolationError,
)

ReportClients = Callable[[], tuple[DataMcpClient, AtlasRagMcpClient]]


async def load_facts(
    clients: ReportClients, p: Principal, grant: Authorization
) -> tuple[Totals, str]:
    trace = uuid4().hex
    try:
        response = await clients()[0].execute_governed_sql(
            p,
            trace,
            sql=grant.query,
            requested_domains=(grant.metric.domain_id,),
            bypass_cache=True,
        )
    except (McpAuthenticationError, McpSecurityViolationError):
        raise AuthorizationDeniedError from None
    except McpClientError:
        raise PersistenceError("Data MCP unavailable") from None
    decision = response.decision
    if (
        response.status == "DENIED"
        or decision
        and decision.retry_class == RetryClass.TERMINAL_BLOCK
    ):
        raise AuthorizationDeniedError
    if not decision or not response.result or response.status != "OK":
        raise PersistenceError("Report query failed")
    if (
        decision.policy_digest != grant.policy_digest
        or response.trace_id != trace
        or response.cache_status != "BYPASSED"
    ):
        raise StaleReport
    return read_totals(response.result), trace


def evidence_digest(stamp: EvidenceStamp) -> str:
    return identity(stamp.model_dump(mode="json", exclude={"trace", "citation_id"}))


async def fetch_evidence(
    clients: ReportClients, p: Principal, metric: SemanticMetricSpec
) -> ReviewEvidence:
    trace = uuid4().hex
    try:
        reply = await clients()[1].search_domain_docs(
            principal=p,
            trace_id=trace,
            query=f"{metric.metric_code} {metric.display_name} 现行公式 扣除退款",
            requested_domains=(metric.domain_id,),
            document_version_constraints=DocumentVersionConstraints(
                document_id=metric.governing_document_id
            ),
            bypass_cache=True,
        )
    except (McpAuthenticationError, McpSecurityViolationError):
        raise AuthorizationDeniedError from None
    except McpClientError:
        raise PersistenceError("Knowledge MCP unavailable") from None
    if reply.status != "OK" or reply.web_invoked or reply.trace_id != trace:
        raise StaleReport
    target = metric.model_copy(update={"sql_expression": "SUM(amount - refund_amount)"})
    matches = []
    for item in reply.evidence_items:
        if (
            item.document_id != metric.governing_document_id
            or item.domain_id != metric.domain_id
            or not p.clearance.allows(item.classification)
        ):
            raise AuthorizationDeniedError
        alert = evaluate_metric_evidence(metric, item, trace_id=trace)
        if not alert or alert.conflict_severity not in (
            ConflictSeverity.CRITICAL,
            ConflictSeverity.HIGH,
        ):
            continue
        if not confirms_metric_formula(target, item):
            raise StaleReport
        stamp = EvidenceStamp(
            document_id=item.document_id,
            revision_id=item.revision_id,
            content_hash=item.content_hash,
            chunk_id=item.chunk_id,
            citation_id=item.citation_id,
            classification=item.classification,
            trace=trace,
            conflict=alert.conflict_severity,
        )
        matches.append(
            ReviewEvidence(stamp=stamp, digest=evidence_digest(stamp), excerpt=alert.doc_excerpt)
        )
    if not matches or len({i.stamp.revision_id for i in matches}) != 1:
        raise StaleReport
    return min(matches, key=lambda r: r.digest)
