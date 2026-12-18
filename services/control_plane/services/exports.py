"""User-owned, bounded monthly CSV requests and cancellation."""

from collections.abc import Callable
from datetime import timedelta

from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.exports import Export, ExportView, RequestExport, Retention
from services.control_plane.schemas.workflow import CommandResult
from services.control_plane.services.capacity import Capacity
from services.control_plane.services.commands import command, tenant
from services.control_plane.services.delegation import delegate
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_files import ExportCipher
from services.control_plane.services.export_policy import authorize_details, check_owner, revalidate
from services.control_plane.services.export_retention import invalidate
from services.control_plane.services.jobs import enqueue
from services.control_plane.services.report_admission import ReportAdmission
from services.control_plane.services.report_sources import guarded
from services.control_plane.services.transactions import Factory, account_key, audit, identity

USER_FILES = 2
TENANT_FILES = 16
LIFETIME = timedelta(hours=24)


class ExportCapacityExceeded(Exception):
    pass


class ExportService:
    def __init__(self, factory: Factory, cipher: Callable[[], ExportCipher]) -> None:
        self.factory = factory
        self.cipher = cipher
        self.registration = ReportAdmission(factory)
        self.readers = Capacity(4)

    def request(
        self, p: Principal, report_id: str, version: int, key: str, body: RequestExport
    ) -> CommandResult:
        org, owner = tenant(p), account_key(p)
        edition_id = identity(report_id, version)

        def write(tx: Tx) -> CommandResult:
            authority = delegate(tx, p)
            scope = authorize_details(tx, p, report_id, edition_id)
            key_id = self.cipher().key_id
            domain = scope.report.domain_id

            def apply(ref: str) -> Export:
                digest = identity(
                    owner, edition_id, authority, scope.grant.policy_digest, body.purpose, key_id
                )
                existing = tx.records.page(Export, {"dedup": digest}, limit=2)
                now = tx.records.now()
                if existing:
                    (old,) = existing
                    check_owner(p, old)
                    if old.expires_at > now:
                        return old
                    invalidate(tx, old, "EXPIRED")
                # Retain the reservation until the last encrypted part has been removed.
                for field, who, limit in (
                    ("owner", owner, USER_FILES),
                    ("tenant", org, TENANT_FILES),
                ):
                    if (
                        len(tx.records.page(Retention, {field: who, "state": "HELD"}, limit=limit))
                        >= limit
                    ):
                        raise ExportCapacityExceeded
                job = enqueue(tx, "REPORT_EXPORT", org, owner, domain, ref, 1)
                row = Export(
                    record_id=ref,
                    tenant=org,
                    owner=owner,
                    domain_id=domain,
                    report_id=report_id,
                    edition_id=edition_id,
                    job_id=job.record_id,
                    purpose=body.purpose,
                    authority_version=authority,
                    epoch=scope.grant.source.epoch,
                    policy_digest=scope.grant.policy_digest,
                    key_id=key_id,
                    dedup=digest,
                    created_at=now,
                    expires_at=now + LIFETIME,
                    total_rows=scope.edition.totals.orders,
                )
                tx.records.add(row)
                tx.records.add(
                    Retention(record_id=ref, tenant=org, owner=owner, ready_at=row.expires_at)
                )
                return row

            result = command(
                tx,
                p,
                "request_export",
                key,
                (report_id, version, body.model_dump()),
                (domain,),
                apply,
            )
            scope.confirm(tx)
            return result

        return self.registration.run(identity("export-tenant", org), write)

    def get(self, p: Principal, ref: str) -> ExportView:
        def read(tx: Tx) -> ExportView:
            row = tx.records.shared(Export, ref)
            scope = revalidate(tx, row, p)
            result = ExportView.model_validate(row.model_dump(include=set(ExportView.model_fields)))
            audit(tx, p, "report_export_status", (row.domain_id,))
            scope.confirm(tx)
            if row.expires_at <= tx.records.now() and row.state in (
                "QUEUED",
                "WRITING",
                "VERIFYING",
                "READY",
            ):
                return result.model_copy(update={"state": "EXPIRED", "sha256": ""})
            return result

        with self.readers.admit():
            return guarded(self.factory, read)

    def cancel(self, p: Principal, ref: str, key: str) -> CommandResult:
        # Stopping a request is permitted even when export rights have since been reduced.
        def write(tx: Tx) -> CommandResult:
            row = tx.records.get(Export, ref)
            check_owner(p, row)
            delegate(tx, p)
            if not tx.domains.get_by_id(row.domain_id).is_active:
                raise AuthorizationDeniedError
            tx.domains.get_domain_epochs((row.domain_id,))

            def stop(_: str) -> Export:
                if row.expires_at <= tx.records.now():
                    raise EntityConflictError
                return invalidate(tx, row, "CANCELLED")

            return command(tx, p, "cancel_export", key, ref, (row.domain_id,), stop)

        with self.readers.admit():
            return guarded(self.factory, write)
