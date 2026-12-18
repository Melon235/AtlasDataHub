import base64
import secrets
from datetime import timedelta
from unittest.mock import patch

import pytest

from services.control_plane.auth.jwt_auth import JwtAuthError
from services.control_plane.auth.sessions import SharedSessions
from services.control_plane.repositories.errors import PersistenceNotConfiguredError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork as Tx
from services.control_plane.repositories.records import MemoryRecords
from services.control_plane.schemas.exports import ExportPart, Retention
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.export_csv import HEADER
from services.control_plane.services.export_download import (
    DownloadService,
    ExportGone,
    VerifySession,
)
from services.control_plane.services.export_files import ExportCipher, FileIntegrityError, part_id
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.jobs import JobService
from services.control_plane.services.report_sources import StaleReport
from tests.stage10.fixtures import staff
from tests.stage12.support import drain, issue
from tests.stage13.support import FINANCE, REQUEST, Exports, exports
from tests.unit.test_data_mcp_tools_e2e import AUTH
from tests.unit.test_dual_mcp_clients import MINTER
from tests.unit.test_repositories_uow import audit


def _download(case: Exports) -> tuple[DownloadService, VerifySession]:
    sessions = SharedSessions(case.factory, lambda: MINTER)

    def verify(tx: Tx) -> None:
        sessions.verify_for_dispatch(tx, case.auth, FINANCE)

    return DownloadService(case.factory, lambda: case.cipher), verify


@pytest.mark.parametrize("change", ["logout", "policy", "cancel", "epoch", "authority"])
def test_long_download_rechecks_before_releasing_next_chunk(change: str) -> None:
    with exports(1001) as case:
        ref = case.submit()
        case.drain()
        download, verify = _download(case)
        plan = download.prepare(FINANCE, ref, verify)
        reader = download.stream(FINANCE, plan, verify)
        first = next(reader)
        assert first.startswith(HEADER) and first.endswith(b"3000,1200,200,1000,1200\r\n")
        assert download.capacity.active == 0
        expected: type[Exception]
        if change == "logout":
            SharedSessions(case.factory, lambda: MINTER).logout(case.auth)
            expected = JwtAuthError
        elif change == "authority":
            issue(case.factory, staff(FINANCE.principal_id))
            expected = JwtAuthError
        elif change == "cancel":
            case.service.cancel(FINANCE, ref, "cancel-reading")
            expected = ExportGone
        elif change == "epoch":
            with case.factory() as tx:
                tx.domains.bump_domain_epoch("sales")
                tx.commit()
            expected = StaleReport
        else:
            with case.factory() as tx:
                policy = tx.rbac_policies.get_by_id("east")
                tx.rbac_policies.upsert(
                    policy.model_copy(update={"is_active": False}), audit=audit("withdraw_east")
                )
                tx.commit()
            expected = AuthorizationDeniedError
        with pytest.raises(expected):
            next(reader)
        with pytest.raises(expected):
            download.prepare(FINANCE, ref, verify, requested=f"bytes={len(first)}-")
        assert download.capacity.active == 0


def test_release_changes_the_reported_column_and_invalidates_the_old_export() -> None:
    with exports(4) as case:
        first = case.submit()
        case.drain()
        d, verify = _download(case)
        plan = d.prepare(FINANCE, first, verify)
        ticket = case.core.prepare(case.report)
        case.core.accept(ticket)
        assert JobService(case.factory).tick()
        case.core.release(ticket)
        drain(case.factory)
        with pytest.raises(StaleReport):
            next(d.stream(FINANCE, plan, verify))
        with pytest.raises(StaleReport):
            case.submit()
        second = case.service.request(FINANCE, case.report, 2, "net-exports", REQUEST).entity_id
        case.drain()
        content = b"".join(d.stream(FINANCE, d.prepare(FINANCE, second, verify), verify))
        assert content == HEADER + b"".join(
            f"{n * 3},1200,200,1000,1000\r\n".encode() for n in range(1, 5)
        )


def test_deadline_precedes_cleanup_and_old_receipts_cannot_restart_an_export() -> None:
    with exports(5) as case:
        ref = case.submit()
        case.drain()
        d, verify = _download(case)
        plan = d.prepare(FINANCE, ref, verify)
        with patch.object(MemoryRecords, "now", return_value=case.row(ref).expires_at):
            assert case.service.get(FINANCE, ref).state == "EXPIRED"
            with pytest.raises(ExportGone):
                next(d.stream(FINANCE, plan, verify))
            assert purge_expired(case.factory)
            assert not purge_expired(case.factory)
            assert case.row(ref).state == "EXPIRED" and not case.row(ref).dedup
            assert case.submit() == ref
            with case.factory() as tx:
                assert tx.records.get(Retention, ref).state == "PURGED"
                assert not tx.records.page(ExportPart, {"export_id": ref})
            assert (
                case.service.request(FINANCE, case.report, 1, "next-request", REQUEST).entity_id
                != ref
            )


def test_encrypted_parts_are_bound_to_authority_edition_trace_and_offset() -> None:
    with exports(5) as case:
        ref = case.submit()
        case.drain()
        row = case.row(ref)
        with case.factory() as tx:
            part = tx.records.get(ExportPart, part_id(ref, 0))
        sealed = base64.b64decode(part.ciphertext, validate=True)
        assert HEADER not in sealed and part.ciphertext not in repr(part)
        assert case.cipher.open(row, part).startswith(HEADER)
        broken = base64.b64encode(sealed[:-1] + bytes([sealed[-1] ^ 1])).decode("ascii")
        for corrupt in (
            part.model_copy(update={"ciphertext": broken}),
            part.model_copy(update={"sql_trace": "1" * 32}),
            part.model_copy(update={"byte_start": 1}),
            part.model_copy(update={"row_count": 4}),
        ):
            with pytest.raises(FileIntegrityError):
                case.cipher.open(row, corrupt)
        with pytest.raises(FileIntegrityError):
            case.cipher.open(
                row.model_copy(update={"expires_at": row.expires_at + timedelta(hours=1)}), part
            )
        for field in ("owner", "tenant", "edition_id", "policy_digest", "job_id"):
            with pytest.raises(FileIntegrityError):
                case.cipher.open(row.model_copy(update={field: "0" * 64}), part)
        with pytest.raises(FileIntegrityError):
            ExportCipher(secrets.token_bytes(32)).open(row, part)


def test_dedicated_file_key_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ATLAS_EXPORT_KEY_HEX", raising=False)
    with pytest.raises(PersistenceNotConfiguredError):
        ExportCipher.from_env(AUTH)
    key = secrets.token_hex(32)
    monkeypatch.setenv("ATLAS_EXPORT_KEY_HEX", key)
    monkeypatch.setenv("ATLAS_SQL_CACHE_KEY", key.upper())
    with pytest.raises(PersistenceNotConfiguredError):
        ExportCipher.from_env(AUTH)
