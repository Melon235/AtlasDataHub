"""Authorize a fixed projection inside the monthly report's exact governed scope."""

from dataclasses import dataclass
from uuid import uuid4

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import MaskingStrategy, Principal, SqlDecisionOutcome
from services.control_plane.schemas.exports import MAX_ROWS, PAGE_SIZE, Export
from services.control_plane.schemas.reports import Edition, Report
from services.control_plane.services.commands import tenant
from services.control_plane.services.delegation import delegate, resolve
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ReportBlocked,
    ScopeValidationError,
)
from services.control_plane.services.report_sources import (
    Authorization,
    StaleReport,
    fence_scope,
    report_scope,
    require_current,
)
from services.control_plane.services.transactions import account_key
from services.data_mcp.catalog import fixed_table_context
from services.data_mcp.policy_compiler import PolicyCompiler, build_sql_decision_audit, order_page


@dataclass(frozen=True)
class ExportScope:
    report: Report
    edition: Edition
    grant: Authorization
    query: str
    limit: int

    def confirm(self, tx: Tx) -> None:
        fence_scope(tx, self.report, self.grant)


def authorize_details(
    tx: Tx, p: Principal, ref: str, edition_id: str, *, cursor: int = 0, limit: int = PAGE_SIZE
) -> ExportScope:
    scope = _authorize_projection(tx, p, ref, edition_id, cursor, limit)
    require_current(scope.report, scope.edition, scope.grant)
    return scope


def authorize_ledger(tx: Tx, p: Principal, ref: str, edition_id: str) -> ExportScope:
    """Authorize stored financial facts against today's ACL and the original edition scope."""
    return _authorize_projection(tx, p, ref, edition_id, 0, 1)


def _authorize_projection(
    tx: Tx, p: Principal, ref: str, edition_id: str, cursor: int, limit: int
) -> ExportScope:
    if "report-exporter" not in p.roles:
        raise AuthorizationDeniedError
    if (
        type(cursor) is not int
        or not 0 <= cursor <= 2**63 - 1
        or limit not in (1, PAGE_SIZE)
        or type(limit) is not int
    ):
        raise ScopeValidationError
    # A concurrent publication cannot overtake this validation and commit.
    tx.records.shared(Report, ref)
    report, edition, grant = report_scope(tx, p, ref, edition_id)
    if edition.totals.orders > MAX_ROWS:
        raise ScopeValidationError
    month = report.month
    table = grant.metric.target_derived_table
    ctx = fixed_table_context(tx, p, uuid4().hex, month.domain_id, table)
    asset = ctx.assets_by_id.get(grant.source.asset_id)
    if asset is None:
        raise AuthorizationDeniedError
    keys = [r for r in asset.schema_columns if r.column_name == "order_id"]
    if len(keys) != 1 or keys[0].data_type != "bigint":
        raise ScopeValidationError
    key = keys[0]
    if (
        key.is_sensitive
        or key.masking_strategy != MaskingStrategy.NONE
        or not p.clearance.allows(key.classification)
    ):
        raise AuthorizationDeniedError
    query = order_page(table, month.region, month.period, cursor, limit).sql(dialect="postgres")
    decision = PolicyCompiler.compile(query, ctx)
    record = build_sql_decision_audit(decision, ctx, created_at=tx.records.now())
    if decision.outcome != SqlDecisionOutcome.ALLOW or not decision.compiled_sql:
        raise ReportBlocked(record)
    if decision.applied_limit != limit or decision.policy_digest != grant.policy_digest:
        raise AuthorizationDeniedError
    tx.audit_traces.append(record.model_copy(update={"action": "report_export_scope"}))
    return ExportScope(report, edition, grant, query, limit)


def check_owner(p: Principal, row: Export) -> None:
    if (
        row.owner != account_key(p)
        or row.tenant != tenant(p)
        or row.domain_id not in p.authorized_domains
    ):
        raise AuthorizationDeniedError


def revalidate(tx: Tx, row: Export, p: Principal | None = None) -> ExportScope:
    if p is None:
        p = resolve(tx, row.owner, row.tenant, row.authority_version)
    else:
        check_owner(p, row)
        if delegate(tx, p) != row.authority_version:
            raise AuthorizationDeniedError
    scope = authorize_details(
        tx,
        p,
        row.report_id,
        row.edition_id,
        cursor=row.last_order_id,
        limit=1 if row.rows_written == row.total_rows else PAGE_SIZE,
    )
    if (
        scope.report.domain_id != row.domain_id
        or scope.grant.source.epoch != row.epoch
        or scope.grant.policy_digest != row.policy_digest
        or scope.edition.totals.orders != row.total_rows
    ):
        raise StaleReport
    return scope
