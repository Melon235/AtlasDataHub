"""Authenticate independently retrievable CSV parts against their immutable owner and edition."""

import base64
import binascii
import hashlib
import hmac
import os
import re
import secrets
from datetime import UTC

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from services.control_plane.auth.jwt_auth import JwtAuthConfig
from services.control_plane.repositories.errors import (
    PersistenceError,
    PersistenceNotConfiguredError,
)
from services.control_plane.schemas.exports import Export, ExportPart
from services.control_plane.services.transactions import identity


class FileIntegrityError(PersistenceError):
    pass


def part_id(ref: str, ordinal: int) -> str:
    return identity("report-export-part", ref, ordinal)


def _context(row: Export, ordinal: int, start: int, length: int, count: int, trace: str) -> bytes:
    return identity(
        "orders-csv-v1",
        row.record_id,
        row.tenant,
        row.owner,
        row.authority_version,
        row.domain_id,
        row.job_id,
        row.key_id,
        row.created_at.astimezone(UTC).isoformat(),
        row.expires_at.astimezone(UTC).isoformat(),
        row.report_id,
        row.edition_id,
        row.purpose,
        row.epoch,
        row.policy_digest,
        row.total_rows,
        ordinal,
        start,
        length,
        count,
        trace,
    ).encode("ascii")


class ExportCipher:
    def __init__(self, key: bytes) -> None:
        if len(key) != 32:
            raise PersistenceNotConfiguredError("Expected a 32-byte export key")
        self._aes = AESGCM(key)
        self.key_id = hashlib.sha256(b"report-export-key-v1" + key).hexdigest()

    @classmethod
    def from_env(cls, auth: JwtAuthConfig | None = None) -> "ExportCipher":
        raw = os.getenv("ATLAS_EXPORT_KEY_HEX", "")
        if not re.fullmatch(r"[a-fA-F0-9]{64}", raw):
            raise PersistenceNotConfiguredError("Configure the dedicated export key")
        key = bytes.fromhex(raw)
        jwt = (auth or JwtAuthConfig.from_env()).signing_secret
        for other in (
            jwt,
            os.getenv("ATLAS_JWT_SECRET", ""),
            os.getenv("ATLAS_SQL_CACHE_KEY", ""),
            os.getenv("WAREHOUSE_MASKING_KEY", ""),
        ):
            if hmac.compare_digest(
                raw.lower().encode(), other.lower().encode()
            ) or hmac.compare_digest(key, other.encode()):
                raise PersistenceNotConfiguredError("Export key must be independent")
        return cls(key)

    def seal(self, row: Export, content: bytes, count: int, trace: str) -> ExportPart:
        if self.key_id != row.key_id:
            raise FileIntegrityError("Export key revision changed")
        nonce = secrets.token_bytes(12)
        aad = _context(row, row.parts, row.size_bytes, len(content), count, trace)
        sealed = nonce + self._aes.encrypt(nonce, content, aad)
        return ExportPart(
            record_id=part_id(row.record_id, row.parts),
            export_id=row.record_id,
            ordinal=row.parts,
            byte_start=row.size_bytes,
            length=len(content),
            row_count=count,
            sql_trace=trace,
            ciphertext=base64.b64encode(sealed).decode("ascii"),
        )

    def open(self, row: Export, part: ExportPart) -> bytes:
        if (
            part.export_id != row.record_id
            or part.record_id != part_id(row.record_id, part.ordinal)
            or part.ordinal >= row.parts
            or part.byte_start + part.length > row.size_bytes
            or self.key_id != row.key_id
        ):
            raise FileIntegrityError("Mismatched export part")
        aad = _context(
            row, part.ordinal, part.byte_start, part.length, part.row_count, part.sql_trace
        )
        try:
            data = base64.b64decode(part.ciphertext, validate=True)
            clear = self._aes.decrypt(data[:12], data[12:], aad)
        except (InvalidTag, ValueError, binascii.Error):
            raise FileIntegrityError("Export part authentication failed") from None
        if len(clear) != part.length:
            raise FileIntegrityError("Invalid part length")
        return clear
