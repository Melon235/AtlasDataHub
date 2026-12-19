"""A correction affects one edition. A separately reviewed window can govern future months."""

import asyncio

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.report_rules import ProposeRule, RuleSlot, RuleWindow
from services.control_plane.schemas.reports import Month, Report, Review, ReviewEvidence
from services.control_plane.schemas.subscriptions import ReportSeries
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.commands import command, has_receipt, tenant
from services.control_plane.services.errors import AuthorizationDeniedError, ScopeValidationError
from services.control_plane.services.finance_math import next_month
from services.control_plane.services.report_gateway import (
    ReportClients,
    evidence_digest,
    fetch_evidence,
)
from services.control_plane.services.report_schedule import series_key
from services.control_plane.services.report_sources import (
    Authorization,
    StaleReport,
    fence_scope,
    guarded,
    report_scope,
)
from services.control_plane.services.transactions import Factory, account_key, audit, identity


def months(base: Month, starts: str, through: str) -> list[Month]:
    current = base.model_copy(update={"period": starts})
    result: list[Month] = []
    while current.period <= through and len(result) < 36:
        result.append(current)
        if current.period == through:
            return result
        current = next_month(current)
    raise ScopeValidationError


def scheduled(tx: Tx, p: Principal, month: Month, grant: Authorization) -> RuleWindow | None:
    slot = tx.records.find(RuleSlot, identity(tenant(p), month.model_dump(mode="json")))
    if not slot:
        return None
    rule = tx.records.get(RuleWindow, slot.window_id)
    base = tx.records.get(Report, rule.report_id)
    if (
        base.tenant != tenant(p)
        or series_key(base) != rule.series
        or base.month.model_copy(update={"period": month.period}) != month
        or not rule.starts <= month.period <= rule.through
        or rule.state != "APPROVED"
        or not rule.proof
        or rule.metric_digest != grant.source.metric_digest
        or rule.asset_id != grant.source.asset_id
        or not p.clearance.allows(rule.proof.classification)
    ):
        raise StaleReport
    return rule


async def verify_rule(
    clients: ReportClients, p: Principal, grant: Authorization, rule: RuleWindow
) -> ReviewEvidence:
    fresh = await fetch_evidence(clients, p, grant.metric)
    if not rule.proof or fresh.digest != evidence_digest(rule.proof):
        raise StaleReport
    return fresh


class RuleService:
    def __init__(self, factory: Factory, clients: ReportClients) -> None:
        self.factory = factory
        self.clients = clients

    def propose(self, p: Principal, ref: str, key: str, body: ProposeRule) -> CommandResult:
        if "report-publisher" not in p.roles:
            raise AuthorizationDeniedError

        def write(tx: Tx) -> CommandResult:
            report, _, grant = report_scope(tx, p, ref)

            def create(uid: str) -> RuleWindow:
                feed = tx.records.get(ReportSeries, series_key(report))
                if report.version != body.expected_version or feed.latest_period >= body.starts:
                    raise StaleReport
                months(report.month, body.starts, body.through)
                if body.supersedes:
                    previous = tx.records.get(RuleWindow, body.supersedes)
                    if (
                        previous.series != feed.record_id
                        or not previous.proof
                        or not p.clearance.allows(previous.proof.classification)
                    ):
                        raise AuthorizationDeniedError
                    if not previous.starts <= body.starts <= body.through <= previous.through:
                        raise EntityConflictError
                row = RuleWindow(
                    record_id=uid,
                    series=series_key(report),
                    report_id=ref,
                    asset_id=grant.source.asset_id,
                    supersedes=body.supersedes or "",
                    metric_digest=grant.source.metric_digest,
                    starts=body.starts,
                    through=body.through,
                    reason=body.reason,
                    proposer=account_key(p),
                    created_at=tx.records.now(),
                )
                tx.records.add(row)
                return row

            result = command(
                tx, p, "rule_propose", key, (ref, body.model_dump()), (report.domain_id,), create
            )
            fence_scope(tx, report, grant)
            return result

        return guarded(self.factory, write)

    def get(self, p: Principal, ref: str) -> RuleWindow:
        if not {"report-publisher", "report-reviewer"}.intersection(p.roles):
            raise AuthorizationDeniedError

        def read(tx: Tx) -> RuleWindow:
            row = tx.records.get(RuleWindow, ref)
            report, _, grant = report_scope(tx, p, row.report_id)
            if row.proof and not p.clearance.allows(row.proof.classification):
                raise AuthorizationDeniedError
            audit(tx, p, "rule_read", (report.domain_id,))
            fence_scope(tx, report, grant)
            return row

        return guarded(self.factory, read)

    def list_for_report(self, p: Principal, ref: str, after: str = "") -> list[RuleWindow]:
        if not {"report-publisher", "report-reviewer"}.intersection(p.roles):
            raise AuthorizationDeniedError

        def read(tx: Tx) -> list[RuleWindow]:
            report, _, grant = report_scope(tx, p, ref)
            rows = tx.records.page(RuleWindow, {"report_id": ref}, after=after)
            if any(
                r.series != series_key(report)
                or (r.proof and not p.clearance.allows(r.proof.classification))
                for r in rows
            ):
                raise AuthorizationDeniedError
            audit(tx, p, "rule_queue", (report.domain_id,))
            fence_scope(tx, report, grant)
            return rows

        return guarded(self.factory, read)

    async def evidence(self, p: Principal, ref: str) -> ReviewEvidence:
        def read(tx: Tx) -> Authorization:
            row = tx.records.get(RuleWindow, ref)
            if "report-reviewer" not in p.roles or row.proposer == account_key(p):
                raise AuthorizationDeniedError
            report, _, grant = report_scope(tx, p, row.report_id)
            if row.state != "PROPOSED" or row.metric_digest != grant.source.metric_digest:
                raise StaleReport
            audit(tx, p, "rule_evidence_scope", (report.domain_id,))
            fence_scope(tx, report, grant)
            return grant

        before = await asyncio.to_thread(guarded, self.factory, read)
        approval = await fetch_evidence(self.clients, p, before.metric)
        if before != await asyncio.to_thread(guarded, self.factory, read):
            raise StaleReport
        return approval

    async def review(self, p: Principal, ref: str, key: str, body: Review) -> CommandResult:
        if "report-reviewer" not in p.roles:
            raise AuthorizationDeniedError
        action = "rule_review"
        actor = account_key(p)

        def inspect(tx: Tx) -> tuple[RuleWindow, Report, Authorization]:
            row = tx.records.get(RuleWindow, ref)
            report, _, grant = report_scope(tx, p, row.report_id)
            if row.proposer == actor or row.series != series_key(report):
                raise AuthorizationDeniedError
            return row, report, grant

        def prepare(tx: Tx) -> tuple[RuleWindow, Report, Authorization] | CommandResult:
            current = inspect(tx)
            row, report, grant = current
            if has_receipt(tx, p, action, key):
                return command(
                    tx, p, action, key, (ref, body.model_dump()), (report.domain_id,), lambda _: row
                )
            if row.version != body.expected_version or row.state != "PROPOSED":
                raise EntityConflictError
            if body.verdict == "APPROVE" and (
                row.asset_id != grant.source.asset_id
                or row.metric_digest != grant.source.metric_digest
            ):
                raise StaleReport
            return current

        initial = await asyncio.to_thread(guarded, self.factory, prepare)
        if isinstance(initial, CommandResult):
            return initial
        proof = (
            await fetch_evidence(self.clients, p, initial[2].metric)
            if body.verdict == "APPROVE"
            else None
        )

        def write(tx: Tx) -> CommandResult:
            current = inspect(tx)
            row, report, grant = current

            def decide(_: str) -> RuleWindow:
                if initial != current:
                    raise StaleReport
                if proof:
                    if proof.digest != body.evidence_digest:
                        raise StaleReport
                    feed = tx.records.shared(ReportSeries, row.series)
                    if feed.latest_period >= row.starts:
                        raise StaleReport
                    slots = [
                        RuleSlot(
                            record_id=identity(report.tenant, month.model_dump(mode="json")),
                            window_id=ref,
                        )
                        for month in months(report.month, row.starts, row.through)
                    ]
                    existing = tx.records.lookup(RuleSlot, [s.record_id for s in slots])
                    if row.supersedes:
                        previous = tx.records.get(RuleWindow, row.supersedes)
                        if (
                            previous.series != row.series
                            or not previous.proof
                            or not p.clearance.allows(previous.proof.classification)
                        ):
                            raise AuthorizationDeniedError
                        if len(existing) != len(slots) or any(
                            s.window_id != row.supersedes for s in existing.values()
                        ):
                            raise EntityConflictError
                        tx.records.save_many([s.advance(window_id=ref) for s in existing.values()])
                    elif existing:
                        raise EntityConflictError
                    else:
                        tx.records.add_many(slots)
                updated = row.advance(
                    state="APPROVED" if proof else "REJECTED",
                    decision=body.reason,
                    reviewer=actor,
                    proof=proof.stamp if proof else None,
                )
                tx.records.save(updated)
                return updated

            result = command(
                tx, p, action, key, (ref, body.model_dump()), (report.domain_id,), decide
            )
            fence_scope(tx, report, grant)
            return result

        return await asyncio.to_thread(guarded, self.factory, write)
