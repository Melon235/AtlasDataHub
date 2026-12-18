"""Compile per caller, validate exact report scope and parse independently governed totals."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import TypeVar
from uuid import uuid4

from pydantic import ValidationError

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    Principal,
    QualityStatus,
    RbacPolicySpec,
    SemanticMetricSpec,
    SqlDecisionOutcome,
)
from services.control_plane.schemas.reports import Edition, Month, Report, Source, Totals
from services.control_plane.services.access import effective_policies
from services.control_plane.services.commands import tenant
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.transactions import Factory, atomic, identity
from services.data_mcp.catalog import policy_context_in_transaction
from services.data_mcp.executor import WarehouseQueryResult
from services.data_mcp.policy_compiler import (
    PolicyCompiler,
    build_sql_decision_audit,
    metric_expression_permitted,
)

T = TypeVar("T")


class StaleReport(EntityConflictError):
    pass


def guarded(factory: Factory, work: Callable[[ControlPlaneUnitOfWork], T]) -> T:
    try:
        return atomic(factory, work)
    except ReportBlocked as exc:
        record = exc.record
        atomic(factory, lambda tx: tx.audit_traces.append(record))
        raise AuthorizationDeniedError from None


@dataclass(frozen=True)
class Authorization:
    source: Source
    metric: SemanticMetricSpec
    query: str
    policy_digest: str
    principal: Principal
    grants: tuple[RbacPolicySpec, ...]


def authorize(tx: ControlPlaneUnitOfWork, p: Principal, month: Month) -> Authorization:
    month = Month.model_validate(month)
    domain = month.domain_id
    if domain not in p.authorized_domains or not tx.domains.get_by_id(domain).is_active:
        raise AuthorizationDeniedError
    metric = tx.semantic_metrics.get_by_code(domain, month.metric_code)
    table = metric.target_derived_table
    if not metric.is_active or not p.clearance.allows(metric.classification):
        raise AuthorizationDeniedError
    if (
        not re.fullmatch(r"derived\.[a-z][a-z0-9_]{0,62}", table)
        or not re.fullmatch(r"\s*sum\s*\(\s*amount\s*\)\s*", metric.sql_expression, re.I)
        or metric.unit not in ("CNY", "元", "人民币")
    ):
        raise ScopeValidationError
    ctx = policy_context_in_transaction(tx, p, uuid4().hex, (domain,))
    query = (
        f"SELECT SUM(amount) AS gross_total, SUM(refund_amount) AS refund_total, "
        f"SUM(amount - refund_amount) AS net_total, COUNT(*) AS orders, "
        f"COUNT(amount) AS priced, COUNT(refund_amount) AS adjusted FROM {table} "
        f"WHERE region = '{month.region}' AND report_month = '{month.period}'"
    )
    decision = PolicyCompiler.compile(query, ctx)
    record = build_sql_decision_audit(decision, ctx, created_at=tx.records.now())
    if decision.outcome != SqlDecisionOutcome.ALLOW or not decision.compiled_sql:
        raise ReportBlocked(record)
    if not metric_expression_permitted(metric, ctx):
        raise AuthorizationDeniedError
    bindings = ctx.bindings_by_derived_table.get(table, ())
    if len(bindings) != 1 or bindings[0].domain_id != domain:
        raise AuthorizationDeniedError
    asset = ctx.assets_by_id[bindings[0].asset_id]
    snap = tx.asset_quality_snapshots.get_latest_for_asset(asset.asset_id)
    if (
        snap.quality_status != QualityStatus.PASS
        or not snap.masking_verified
        or snap.domain_id != domain
    ):
        raise StaleReport
    tx.audit_traces.append(record.model_copy(update={"action": "report_scope_check"}))
    source = Source(
        asset_id=asset.asset_id,
        scope=identity(
            decision.compiled_sql,
            asset.model_dump(mode="json"),
            bindings[0].model_dump(mode="json"),
        ),
        batch_id=snap.snapshot_id,
        metric_id=metric.metric_id,
        metric_digest=identity(metric.model_dump(mode="json")),
        document_id=metric.governing_document_id,
        revision_id=metric.governing_doc_revision_id,
        content_hash=metric.governing_doc_content_hash,
        epoch=ctx.domain_epochs[domain],
    )
    return Authorization(source, metric, query, decision.policy_digest, p, ctx.policies)


def report_scope(
    tx: ControlPlaneUnitOfWork, p: Principal, ref: str, edition_id: str | None = None
) -> tuple[Report, Edition, Authorization]:
    report = tx.records.get(Report, ref)
    if tenant(p) != report.tenant or report.domain_id != report.month.domain_id:
        raise AuthorizationDeniedError
    edition = tx.records.get(Edition, edition_id or report.current_id)
    if edition.report_id != ref or (
        edition.proof and not p.clearance.allows(edition.proof.classification)
    ):
        raise AuthorizationDeniedError
    grant = authorize(tx, p, report.month)
    if (
        grant.source.scope != edition.source.scope
        or grant.source.asset_id != edition.source.asset_id
        or grant.source.metric_id != edition.source.metric_id
    ):
        raise AuthorizationDeniedError
    return report, edition, grant


def require_current(report: Report, edition: Edition, live: Authorization) -> None:
    if (
        report.current_id != edition.record_id
        or report.version != edition.sequence
        or live.source.batch_id != edition.source.batch_id
        or live.source.metric_digest != edition.source.metric_digest
    ):
        raise StaleReport


def fence_scope(tx: ControlPlaneUnitOfWork, report: Report, live: Authorization) -> None:
    if tuple(effective_policies(tx, live.principal, (report.domain_id,))) != live.grants:
        raise AuthorizationDeniedError
    if tx.domains.active_epochs_for_publication((report.domain_id,)) != {
        report.domain_id: live.source.epoch
    }:
        raise StaleReport


def read_totals(result: WarehouseQueryResult) -> Totals:
    if (
        result.truncated_by_bytes
        or result.row_count != 1
        or result.columns
        != ("gross_total", "refund_total", "net_total", "orders", "priced", "adjusted")
    ):
        raise StaleReport
    gross, refund, net, orders, priced, adjusted = result.rows[0]
    if any(type(n) is not int or n != orders for n in (orders, priced, adjusted)):
        raise StaleReport

    def cents(value: object) -> int:
        if not re.fullmatch(r"[0-9]{1,15}(?:\.[0-9]{1,2}0*)?", str(value)):
            raise StaleReport
        return int(Decimal(str(value)) * 100)

    try:
        return Totals(gross=cents(gross), refund=cents(refund), net=cents(net), orders=orders)
    except (InvalidOperation, ValidationError):
        raise StaleReport from None
