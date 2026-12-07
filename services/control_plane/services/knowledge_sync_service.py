"""Governed publication of local knowledge through injected storage and sync ports."""

import base64
import binascii
import hashlib
import re
import unicodedata
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from time import sleep
from typing import Literal, Protocol, Self, TypeVar

from pydantic import AwareDatetime, Field, ValidationError, field_validator, model_validator

from services.control_plane.repositories.errors import (
    ConcurrentWriteConflictError,
    EntityNotFoundError,
    IdempotencyConflictError,
    PersistenceError,
)
from services.control_plane.repositories.idempotency import IdempotencyRecord
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    ClearanceLevel,
    DataAssetSpec,
    DomainSlug,
    FrozenContractModel,
    NonBlankStr,
    Principal,
)
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ConcurrencyRetryPolicy,
    WriteResult,
    _full_jitter,
    _record,
    _trace,
    compute_request_fingerprint,
)

KNOWLEDGE_INGEST_ROLES = frozenset(
    {"admin", "data_steward", "pipeline_worker", "knowledge-steward"}
)
MAX_BYTES = 10 * 1024 * 1024
_ACTION = "ingest_domain_knowledge"
_DEFAULT_RETRY = ConcurrencyRetryPolicy()
Code = Literal[
    "INVALID_KNOWLEDGE_PATH",
    "KNOWLEDGE_WRITE_FAILED",
    "ATLASRAG_SYNC_FAILED",
    "ATLASRAG_SYNC_TIMEOUT",
    "SYNC_REVISION_MISMATCH",
]
T = TypeVar("T")


class KnowledgeSyncError(Exception):
    def __init__(self, reason_code: Code) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


def check_relative_path(path: str, *, document: bool = False) -> str:
    if (
        "\\" in path
        or ".." in path
        or any(unicodedata.category(c) in {"Cc", "Cf"} for c in path)
        or any(not p or p.startswith((".", "-")) for p in path.split("/"))
        or re.match(r"^[A-Za-z]:", path)
        or (document and not path.lower().endswith((".md", ".txt", ".pdf", ".docx", ".xlsx")))
    ):
        raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
    return path


class KnowledgeDocumentIngestRequest(FrozenContractModel):
    domain_id: DomainSlug
    asset_id: NonBlankStr
    binding_id: NonBlankStr
    document_id: NonBlankStr
    document_version: NonBlankStr
    relative_file_name: NonBlankStr
    classification: ClearanceLevel = ClearanceLevel.INTERNAL
    content_text: NonBlankStr | None = Field(default=None, max_length=MAX_BYTES)
    content_base64: NonBlankStr | None = Field(default=None, max_length=4 * ((MAX_BYTES + 2) // 3))
    asset_name: NonBlankStr | None = None
    description: str = ""
    trigger_sync: bool = True

    @model_validator(mode="before")
    @classmethod
    def _file_name(cls, value: object) -> object:
        if isinstance(value, dict) and isinstance(name := value.get("relative_file_name"), str):
            check_relative_path(name, document=True)
        return value

    def content_bytes(self) -> bytes:
        if (self.content_text is None) == (self.content_base64 is None):
            raise ValueError("exactly one content representation is required")
        if self.content_text is not None:
            data = self.content_text.encode("utf-8")
        else:
            try:
                data = base64.b64decode(self.content_base64 or "", validate=True)
            except (ValueError, binascii.Error):
                raise ValueError("invalid base64") from None
        if not 1 <= len(data) <= MAX_BYTES:
            raise ValueError("invalid document size")
        if (
            self.content_text is not None
            or self.relative_file_name.lower().endswith((".md", ".txt"))
        ) and b"\0" in data:
            raise ValueError("NUL in a text document")
        return data

    @model_validator(mode="after")
    def _content(self) -> Self:
        self.content_bytes()
        return self


class KnowledgeFileWriteReceipt(FrozenContractModel):
    relative_path: NonBlankStr
    content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    byte_size: int = Field(ge=1)

    @field_validator("relative_path")
    @classmethod
    def _relative_document(cls, value: str) -> str:
        return check_relative_path(value, document=True)


class AtlasRagSyncReceipt(FrozenContractModel):
    sync_id: NonBlankStr
    status: Literal["SUCCEEDED", "SKIPPED"]
    observed_revision_id: NonBlankStr
    observed_content_hash: NonBlankStr
    command_argv: tuple[NonBlankStr, ...] = ()
    completed_at: AwareDatetime


class KnowledgeIngestResult(FrozenContractModel):
    domain_id: DomainSlug
    asset: DataAssetSpec
    binding: AssetBindingSpec
    file_receipt: KnowledgeFileWriteReceipt
    sync_receipt: AtlasRagSyncReceipt
    previous_domain_epoch: int = Field(ge=1)
    new_domain_epoch: int = Field(ge=2)
    web_invoked: Literal[False] = False

    @model_validator(mode="after")
    def _publication(self) -> Self:
        if (
            self.new_domain_epoch != self.previous_domain_epoch + 1
            or self.asset.asset_type != AssetType.KNOWLEDGE_DOC
            or self.asset.domain_id != self.domain_id
            or self.binding.domain_id != self.domain_id
            or self.binding.asset_id != self.asset.asset_id
            or not self.binding.masking_pushed_down
            or not self.binding.knowledge_document_id
            or self.binding.knowledge_revision_id != self.sync_receipt.observed_revision_id
            or self.file_receipt.content_sha256 != self.sync_receipt.observed_content_hash
        ):
            raise ValueError("inconsistent knowledge publication")
        return self


@dataclass
class KnowledgeStagedFile:
    receipt: KnowledgeFileWriteReceipt
    accepted: bool = False
    commit_unknown: bool = False


class KnowledgeFileOperations(Protocol):
    def validate_serving_scope(
        self,
        relative_path: str,
        request: KnowledgeDocumentIngestRequest,
        principal: Principal,
        byte_size: int,
    ) -> None: ...

    def stage_write(
        self, relative_path: str, data: bytes
    ) -> AbstractContextManager[KnowledgeStagedFile]: ...


class KnowledgeDirectoryWriter(Protocol):
    def serialized(self) -> AbstractContextManager[KnowledgeFileOperations]: ...


class AtlasRagSyncRunner(Protocol):
    def run_sync(
        self,
        *,
        domain_id: str,
        knowledge_dir_relpath: str,
        relative_path: str,
        document_id: str,
        content_sha256: str,
        trace_id: str,
    ) -> AtlasRagSyncReceipt: ...


def _authorize(
    u: ControlPlaneUnitOfWork, p: Principal, r: KnowledgeDocumentIngestRequest
) -> tuple[str, DataAssetSpec | None]:
    try:
        domain = u.domains.get_by_id(r.domain_id)
    except EntityNotFoundError:
        raise AuthorizationDeniedError from None
    if not domain.is_active:
        raise AuthorizationDeniedError
    u.domains.get_domain_epochs((r.domain_id,))
    directory = check_relative_path(domain.knowledge_dir_relpath)
    domains = u.domains.list_domains(active_only=False)
    for other in domains:
        if other.domain_id != r.domain_id and (
            (directory + "/").startswith(other.knowledge_dir_relpath + "/")
            or (other.knowledge_dir_relpath + "/").startswith(directory + "/")
        ):
            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
    asset: DataAssetSpec | None
    try:
        asset = u.data_assets.get_by_id(r.asset_id)
    except EntityNotFoundError:
        asset = None
    else:
        if (
            not asset.is_active
            or asset.domain_id != r.domain_id
            or asset.asset_type != AssetType.KNOWLEDGE_DOC
            or not p.clearance.allows(asset.classification)
            or any(not p.clearance.allows(c.classification) for c in asset.schema_columns)
        ):
            raise AuthorizationDeniedError
    try:
        binding = u.asset_bindings.get_by_id(r.binding_id)
    except EntityNotFoundError:
        pass
    else:
        if (binding.domain_id, binding.asset_id) != (r.domain_id, r.asset_id):
            raise AuthorizationDeniedError
    path = f"{directory}/{r.relative_file_name}"
    # A domain directory can be reassigned while its old files are still bound.
    # The CLI scans every sibling, so checking ownership of the destination alone is insufficient.
    for b in u.asset_bindings.list_by_domains(tuple(d.domain_id for d in domains)):
        if b.domain_id != r.domain_id:
            if b.raw_source_ref and b.raw_source_ref.startswith(directory + "/"):
                raise AuthorizationDeniedError
            continue
        if (
            b.binding_id == r.binding_id
            and b.knowledge_revision_id
            and b.raw_source_ref
            and (b.raw_source_ref != path or b.knowledge_document_id != r.document_id)
        ):
            raise AuthorizationDeniedError
        if b.asset_id != r.asset_id and (
            b.raw_source_ref == path
            or (
                b.knowledge_document_id == r.document_id
                and u.data_assets.get_by_id(b.asset_id).asset_type == AssetType.KNOWLEDGE_DOC
            )
        ):
            raise AuthorizationDeniedError
    return directory, asset


class KnowledgeSyncService:
    def __init__(
        self,
        uow_factory: Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]],
        writer: KnowledgeDirectoryWriter,
        sync_runner: AtlasRagSyncRunner,
        retry_policy: ConcurrencyRetryPolicy = _DEFAULT_RETRY,
        *,
        sleep_fn: Callable[[float], None] = sleep,
        jitter_fn: Callable[[float], float] = _full_jitter,
    ) -> None:
        self._factory, self._writer, self._runner = uow_factory, writer, sync_runner
        self._policy, self._sleep, self._jitter = retry_policy, sleep_fn, jitter_fn

    def _retry(self, fn: Callable[[], T]) -> T:
        delay = min(self._policy.base_delay_seconds, self._policy.max_delay_seconds)
        for attempt in range(self._policy.max_attempts):
            try:
                return fn()
            except ConcurrentWriteConflictError:
                if attempt + 1 == self._policy.max_attempts:
                    raise
            self._sleep(max(0, min(delay, self._jitter(delay))))
            delay = min(2 * delay, self._policy.max_delay_seconds)
        raise AssertionError("invalid retry policy")

    def ingest_document(
        self,
        principal: Principal,
        request: KnowledgeDocumentIngestRequest,
        trace_id: str | None = None,
    ) -> WriteResult[KnowledgeIngestResult]:
        if KNOWLEDGE_INGEST_ROLES.isdisjoint(principal.roles) or not principal.clearance.allows(
            request.classification
        ):
            raise AuthorizationDeniedError
        try:
            principal.resolve_effective_domains((request.domain_id,))
        except ValueError:
            raise AuthorizationDeniedError from None
        trace = _trace(trace_id)
        tid = trace.correlation_id
        check_relative_path(request.relative_file_name, document=True)
        data = request.content_bytes()
        digest = hashlib.sha256(data).hexdigest()
        fingerprint = compute_request_fingerprint(
            principal.principal_id, _ACTION, request.asset_id, request.model_dump_json()
        )

        def inspect(
            u: ControlPlaneUnitOfWork,
        ) -> tuple[str, DataAssetSpec | None, KnowledgeIngestResult | None]:
            entry = u.audit_traces.get_idempotency_record(tid)
            if entry and (entry.principal_id, entry.action, entry.request_fingerprint) != (
                principal.principal_id,
                _ACTION,
                fingerprint,
            ):
                raise IdempotencyConflictError()
            directory, current_asset = _authorize(u, principal, request)
            if not entry:
                return directory, current_asset, None
            if current_asset is None:
                raise AuthorizationDeniedError
            try:
                stored = KnowledgeIngestResult.model_validate(entry.response_entity)
            except ValidationError:
                raise IdempotencyConflictError from None
            if (
                stored.domain_id,
                stored.asset.asset_id,
                stored.binding.binding_id,
                stored.binding.knowledge_document_id,
                stored.file_receipt.content_sha256,
                stored.file_receipt.relative_path,
                stored.asset.classification,
            ) != (
                request.domain_id,
                request.asset_id,
                request.binding_id,
                request.document_id,
                digest,
                f"{directory}/{request.relative_file_name}",
                request.classification,
            ):
                raise IdempotencyConflictError
            if not principal.clearance.allows(stored.asset.classification) or any(
                not principal.clearance.allows(column.classification)
                for column in stored.asset.schema_columns
            ):
                raise AuthorizationDeniedError
            return directory, current_asset, stored

        def preflight() -> tuple[str, DataAssetSpec | None, KnowledgeIngestResult | None]:
            with self._factory() as u:
                u.set_read_only()
                return inspect(u)

        self._retry(preflight)
        with self._writer.serialized() as files:
            directory, _, stored = self._retry(preflight)
            path = f"{directory}/{request.relative_file_name}"
            files.validate_serving_scope(path, request, principal, len(data))
            if stored:
                return WriteResult(entity=stored, trace_id=tid, idempotent_replay=True)
            with files.stage_write(path, data) as stage:
                f = stage.receipt
                if (f.relative_path, f.byte_size, f.content_sha256) != (path, len(data), digest):
                    raise KnowledgeSyncError("KNOWLEDGE_WRITE_FAILED")
                if request.trigger_sync:
                    sync = self._runner.run_sync(
                        domain_id=request.domain_id,
                        knowledge_dir_relpath=directory,
                        relative_path=path,
                        document_id=request.document_id,
                        content_sha256=digest,
                        trace_id=tid,
                    )
                    if sync.status != "SUCCEEDED" or sync.observed_content_hash != digest:
                        raise KnowledgeSyncError("SYNC_REVISION_MISMATCH")
                else:
                    sync = AtlasRagSyncReceipt(
                        sync_id=f"skip_{tid}",
                        status="SKIPPED",
                        observed_revision_id=f"rev_{digest[:16]}",
                        observed_content_hash=digest,
                        completed_at=datetime.now(UTC),
                    )
                asset = DataAssetSpec(
                    domain_id=request.domain_id,
                    asset_id=request.asset_id,
                    asset_type=AssetType.KNOWLEDGE_DOC,
                    classification=request.classification,
                    asset_name=request.asset_name or request.document_id,
                    description=request.description,
                )
                binding = AssetBindingSpec(
                    domain_id=request.domain_id,
                    asset_id=request.asset_id,
                    binding_id=request.binding_id,
                    knowledge_document_id=request.document_id,
                    knowledge_revision_id=sync.observed_revision_id,
                    raw_source_ref=path,
                    masking_pushed_down=True,
                )
                commit_started = False

                def publish() -> KnowledgeIngestResult:
                    nonlocal commit_started
                    with self._factory() as u:
                        current, old_asset, replay = inspect(u)
                        if replay:
                            raise IdempotencyConflictError
                        if current != directory:
                            raise KnowledgeSyncError("INVALID_KNOWLEDGE_PATH")
                        epoch = u.domains.get_domain_epochs((request.domain_id,))[request.domain_id]
                        published_asset = (
                            asset.model_copy(update={"schema_columns": old_asset.schema_columns})
                            if old_asset
                            else asset
                        )
                        result = KnowledgeIngestResult(
                            domain_id=request.domain_id,
                            asset=published_asset,
                            binding=binding,
                            file_receipt=f,
                            sync_receipt=sync,
                            previous_domain_epoch=epoch,
                            new_domain_epoch=epoch + 1,
                        )
                        audit = _record(principal, _ACTION, trace, (request.domain_id,)).model_copy(
                            update={"rag_revision_ids": (sync.observed_revision_id,)}
                        )
                        u.data_assets.publish_knowledge_document(
                            published_asset,
                            binding,
                            audit=audit,
                            idempotency=IdempotencyRecord(
                                trace_id=tid,
                                principal_id=principal.principal_id,
                                action=_ACTION,
                                request_fingerprint=fingerprint,
                                response_entity=result.model_dump(mode="json"),
                            ),
                        )
                        if (
                            u.domains.get_domain_epochs((request.domain_id,))[request.domain_id]
                            != epoch + 1
                        ):
                            raise PersistenceError()
                        commit_started = True
                        try:
                            u.commit()
                        except ConcurrentWriteConflictError:
                            commit_started = False
                            raise
                        return result

                try:
                    result = self._retry(publish)
                except Exception:
                    if not commit_started:
                        raise

                    def resolve() -> IdempotencyRecord | None:
                        with self._factory() as fresh:
                            fresh.domains.lock_epoch_for_recovery(request.domain_id)
                            return fresh.audit_traces.get_idempotency_record(tid)

                    try:
                        committed = self._retry(resolve)
                    except Exception:
                        # Unknown commit outcome: keep the candidate rather than undo a possibly published revision.
                        stage.commit_unknown = True
                        raise PersistenceError(
                            "Knowledge publication needs reconciliation"
                        ) from None
                    if not committed or committed.request_fingerprint != fingerprint:
                        raise
                    stage.accepted = True
                    with self._factory() as fresh:
                        _, _, confirmed = inspect(fresh)
                    if confirmed is None:
                        raise PersistenceError() from None
                    result = confirmed
                stage.accepted = True
                return WriteResult(entity=result, trace_id=tid)
