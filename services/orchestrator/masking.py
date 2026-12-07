"""Deterministic write-time transforms and value-free quality evidence."""

import hashlib
import hmac
import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from decimal import ROUND_FLOOR, Decimal

from services.control_plane.schemas.contracts import (
    AssetQualitySnapshot,
    ColumnMaskingRule,
    FrozenContractModel,
    MaskingStrategy,
    QualityStatus,
)
from services.control_plane.services.shadow_swap_service import ShadowSwapQualityThresholds

# Portable PostgreSQL/Python pattern for plaintext in otherwise unrestricted text.
PLAINTEXT_PATTERN = (
    r"(^|[^0-9])([1][3-9][0-9]{9}|[0-9]{17}[0-9Xx])([^0-9]|$)"
    r"|[A-Za-z0-9._+-]{1,64}@[A-Za-z0-9.-]{1,253}[.][A-Za-z]{2,63}"
)
_THRESHOLDS = ShadowSwapQualityThresholds()
Row = Mapping[str, object]
Rules = Sequence[ColumnMaskingRule]


class MaskingVerificationFinding(FrozenContractModel):
    code: str
    column_name: str | None = None


class StagingQualityReport(FrozenContractModel):
    row_count: int
    null_rate: float
    freshness_lag_seconds: int
    masking_verified: bool
    quality_status: QualityStatus
    findings: tuple[MaskingVerificationFinding, ...]

    def to_snapshot(
        self, *, asset_id: str, domain_id: str, snapshot_id: str, checked_at: datetime
    ) -> AssetQualitySnapshot:
        return AssetQualitySnapshot(
            **self.model_dump(exclude={"findings"}),
            asset_id=asset_id,
            domain_id=domain_id,
            snapshot_id=snapshot_id,
            checked_at=checked_at,
        )


def names(rules: Rules) -> tuple[str, ...]:
    keys = tuple(r.column_name for r in rules)
    if (
        not keys
        or any(r.is_sensitive and r.masking_strategy == MaskingStrategy.NONE for r in rules)
        or len(set(keys)) != len(keys)
        or any(not re.fullmatch("[a-z_][a-z0-9_]{0,62}", k) for k in keys)
    ):
        raise ValueError("INVALID_COLUMN_CONTRACT")
    return keys


def _mask(value: object, strategy: MaskingStrategy, salt: str) -> object:
    if value is None or strategy == MaskingStrategy.REDACT_NULL:
        return None
    if strategy == MaskingStrategy.NONE:
        return value
    text = str(value)
    if strategy in (MaskingStrategy.HASH_SHA256, MaskingStrategy.PGCRYPTO_HMAC):
        if not salt or not isinstance(value, str):
            raise ValueError("INVALID_HASH_INPUT")
        if strategy == MaskingStrategy.HASH_SHA256:
            return hashlib.sha256(salt.encode() + b"\x00" + text.encode()).hexdigest()
        return hmac.new(salt.encode(), text.encode(), hashlib.sha256).hexdigest()
    if strategy == MaskingStrategy.PARTIAL_MASK:
        return "****" + (text[-4:] if len(text) > 4 else "")
    if strategy == MaskingStrategy.GENERALIZE:
        try:
            number = Decimal(text)
            if not number.is_finite() or number.adjusted() >= 38:
                raise ValueError
            bucket = int(number.to_integral_value(rounding=ROUND_FLOOR)) // 1000 * 1000
        except (ArithmeticError, ValueError):
            raise ValueError("INVALID_BUCKET_INPUT") from None
        return f"{bucket}..{bucket + 999}"
    raise ValueError("UNSUPPORTED_MASKING_STRATEGY")


def apply_masking_rules(
    rows: Sequence[Row], schema_columns: Rules, *, hash_salt: str
) -> list[dict[str, object]]:
    names(schema_columns)
    return [
        {
            r.column_name: _mask(row[r.column_name], r.masking_strategy, hash_salt)
            for r in schema_columns
            if r.masking_strategy != MaskingStrategy.DROP_COLUMN
        }
        for row in rows
    ]


def build_pgcrypto_select_expressions(schema_columns: Rules) -> tuple[str, ...]:
    names(schema_columns)
    result = []
    secret = "convert_to(current_setting('atlasdh.masking_key'), 'UTF8')"
    for r in schema_columns:
        col = f'"{r.column_name}"'
        data = f"convert_to({col}::text, 'UTF8')"
        match r.masking_strategy:
            case MaskingStrategy.HASH_SHA256:
                expr = f"encode(public.digest({secret} || decode('00','hex') || {data}, 'sha256'), 'hex')"
            case MaskingStrategy.PGCRYPTO_HMAC:
                expr = f"encode(public.hmac({data},{secret},'sha256'),'hex')"
            case MaskingStrategy.PARTIAL_MASK:
                expr = f"CASE WHEN {col} IS NULL THEN NULL WHEN length({col}::text)>4 THEN '****' || right({col}::text,4) ELSE '****' END"
            case MaskingStrategy.REDACT_NULL:
                expr = "NULL::text"
            case MaskingStrategy.GENERALIZE:
                whole = f"floor({col}::numeric)"
                low = f"({whole} - mod(mod({whole},1000)+1000,1000))"
                expr = f"{low}::text || '..' || ({low}+999)::text"
            case MaskingStrategy.DROP_COLUMN:
                continue
            case MaskingStrategy.NONE:
                expr = col
        result.append(f"{expr} AS {col}")
    if not result:
        raise ValueError("EMPTY_PROJECTION")
    return tuple(result)


def quality_report(
    count: int,
    null_rate: float,
    lag: int,
    findings: Sequence[MaskingVerificationFinding],
    thresholds: ShadowSwapQualityThresholds,
) -> StagingQualityReport:
    issues = list(findings)
    for failed, code in (
        (count < max(1, thresholds.min_row_count), "EMPTY_STAGING_TABLE"),
        (null_rate > thresholds.max_null_rate, "NULL_RATE_EXCEEDED"),
        (lag < 0 or lag > thresholds.max_freshness_lag_seconds, "FRESHNESS_LAG_EXCEEDED"),
    ):
        if failed:
            issues.append(MaskingVerificationFinding(code=code))
    return StagingQualityReport(
        row_count=count,
        null_rate=null_rate,
        freshness_lag_seconds=max(0, lag),
        masking_verified=not findings,
        quality_status=QualityStatus.FAIL if issues else QualityStatus.PASS,
        findings=tuple(issues),
    )


def evaluate_staging_batch(
    rows: Sequence[Row],
    schema_columns: Rules,
    *,
    raw_rows: Sequence[Row],
    hash_salt: str,
    freshness_lag_seconds: int,
    thresholds: ShadowSwapQualityThresholds = _THRESHOLDS,
) -> StagingQualityReport:
    expected = apply_masking_rules(raw_rows, schema_columns, hash_salt=hash_salt)
    mismatch = set()
    nulls = 0
    checked = [
        r
        for r in schema_columns
        if r.masking_strategy not in (MaskingStrategy.REDACT_NULL, MaskingStrategy.DROP_COLUMN)
    ]
    if len(expected) != len(rows):
        mismatch.add("BATCH")
    sensitive_values = {
        str(raw[r.column_name])
        for raw in raw_rows
        for r in schema_columns
        if r.is_sensitive and raw[r.column_name] is not None and str(raw[r.column_name])
    }
    secret_lengths = sorted({len(secret) for secret in sensitive_values})
    for row, source, target in zip(rows, raw_rows, expected, strict=False):
        if row.keys() != target.keys():
            mismatch.add("SCHEMA")
        nulls += sum(row.get(r.column_name) is None for r in checked)
        for r in schema_columns:
            k = r.column_name
            value = row.get(k)
            if r.masking_strategy == MaskingStrategy.NONE and value is not None:
                if (
                    r.data_type == "numeric"
                    and (isinstance(value, bool) or not isinstance(value, (int, float, Decimal)))
                ) or (r.data_type == "text" and not isinstance(value, str)):
                    mismatch.add(k)
                shown = str(value)
                if re.search(PLAINTEXT_PATTERN, shown) or any(
                    shown[i : i + size] in sensitive_values
                    for size in secret_lengths
                    if size <= len(shown)
                    for i in range(len(shown) - size + 1)
                ):
                    mismatch.add(k)
            if k in target and (
                row.get(k) != target[k]
                or (r.is_sensitive and row.get(k) is not None and row[k] == source[k])
            ):
                mismatch.add(k)
    return quality_report(
        len(rows),
        nulls / max(1, len(checked) * len(rows)),
        freshness_lag_seconds,
        [
            MaskingVerificationFinding(code="MASKING_NOT_VERIFIED", column_name=k)
            for k in sorted(mismatch)
        ],
        thresholds,
    )
