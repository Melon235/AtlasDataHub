from hashlib import sha256

import pytest

from services.control_plane.schemas.contracts import ColumnMaskingRule
from services.control_plane.schemas.contracts import MaskingStrategy as M
from services.orchestrator.masking import (
    apply_masking_rules,
    build_pgcrypto_select_expressions,
    evaluate_staging_batch,
)


def rule(name: str, strategy: M) -> ColumnMaskingRule:
    return ColumnMaskingRule(
        column_name=name,
        data_type="text",
        masking_strategy=strategy,
        is_sensitive=strategy != M.NONE,
    )


def test_transforms_and_independent_evidence() -> None:
    rules = tuple(
        rule(k, s)
        for k, s in (
            ("id", M.HASH_SHA256),
            ("owner", M.PARTIAL_MASK),
            ("email", M.REDACT_NULL),
            ("band", M.GENERALIZE),
            ("unused", M.DROP_COLUMN),
        )
    )
    source = [
        dict(
            id="identifier",
            owner="abcdefgh",
            email="owner@example.invalid",
            band=-10,
            unused="omitted",
        )
    ]
    rows = apply_masking_rules(source, rules, hash_salt="salt")
    assert rows == [
        dict(
            id=sha256(b"salt\0identifier").hexdigest(),
            owner="****efgh",
            email=None,
            band="-1000..-1",
        )
    ]
    report = evaluate_staging_batch(
        rows, rules, raw_rows=source, hash_salt="salt", freshness_lag_seconds=0
    )
    assert report.masking_verified and report.quality_status == "PASS" and report.null_rate == 0
    for k in rows[0]:
        bad = [rows[0] | {k: source[0][k]}]
        failed = evaluate_staging_batch(
            bad, rules, raw_rows=source, hash_salt="salt", freshness_lag_seconds=0
        )
        assert not failed.masking_verified and failed.quality_status == "FAIL"
        assert "owner@example.invalid" not in failed.model_dump_json()
    assert len(build_pgcrypto_select_expressions(rules)) == 4
    with pytest.raises(ValueError, match="INVALID_COLUMN_CONTRACT"):
        build_pgcrypto_select_expressions((rule("invalid name", M.NONE),))


@pytest.mark.parametrize(
    ("values", "age", "code"),
    [
        ([], 0, "EMPTY_STAGING_TABLE"),
        ([None], 0, "NULL_RATE_EXCEEDED"),
        (["ok"], 3601, "FRESHNESS_LAG_EXCEEDED"),
    ],
)
def test_quality_thresholds(values: list[str | None], age: int, code: str) -> None:
    rows = [{"name": v} for v in values]
    report = evaluate_staging_batch(
        rows, (rule("name", M.NONE),), raw_rows=rows, hash_salt="salt", freshness_lag_seconds=age
    )
    assert report.quality_status == "FAIL" and report.findings[0].code == code


@pytest.mark.parametrize(
    "label", ["contact 15500000001", "id=123456789012345678", "a@sample.invalid", "owner EMP-1012"]
)
def test_unmasked_identifiers_in_public_text(label: str) -> None:
    rules = (rule("employee_id", M.HASH_SHA256), rule("label", M.NONE))
    raw = [{"employee_id": "EMP-1012", "label": label}]
    masked = apply_masking_rules(raw, rules, hash_salt="local")
    report = evaluate_staging_batch(
        masked, rules, raw_rows=raw, hash_salt="local", freshness_lag_seconds=0
    )
    assert not report.masking_verified and report.quality_status == "FAIL"
    assert report.findings[0].column_name == "label" and label not in report.model_dump_json()
