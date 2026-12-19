import hashlib
import io
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from scripts.settlement_manifest import build, main
from services.control_plane.schemas.deliveries import Declaration
from tests.stage15.support import batch, mirrored


def test_issuer_example(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "external.jsonl"
    raw = batch(*mirrored(3)).model_dump_json()
    path.write_text(raw + "\r\n")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "settlement_manifest",
            str(path),
            "--source",
            "ERP",
            "--period",
            "2026-09",
            "--edition-id",
            "f" * 64,
            "--expected-version",
            "2",
            "--reference",
            "original",
            "--cutoff",
            "2026-10-01T00:00:00+08:00",
            "--reason",
            "核对银行流水",
        ],
    )
    assert main() == 0
    text = capsys.readouterr().out
    assert "pay-3" not in text and "return-3" not in text
    plan = Declaration.model_validate_json(text)
    canonical = [
        "settlement-v1",
        "ERP",
        1,
        [
            ["pay-3", 3, "PAYMENT", 1200, "2026-09-01T04:00:00.000000+00:00"],
            ["return-3", 3, "REFUND", 200, "2026-09-01T04:00:00.000000+00:00"],
        ],
    ]
    digest = hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode()).digest()
    seed = hashlib.sha256(b"atlas-settlement-v1").digest()
    assert plan.digest == hashlib.sha256(seed + digest).hexdigest()
    assert plan.parts == 1 and plan.expected.events == 2 and plan.expected.payments == 1200
    path.write_text("invalid raw event #private")
    with pytest.raises(SystemExit) as exc:
        main()
    captured = capsys.readouterr()
    assert exc.value.code == 2 and not captured.out and "#private" not in captured.err


def test_oversized_and_cross_source_records_rejected() -> None:
    data = batch(*mirrored(3)).model_dump_json().encode()
    for raw in (data, b" " * 65537 + data):
        with pytest.raises(ValueError):
            build(
                io.BytesIO(raw),
                source="BANK",
                period="2026-09",
                edition_id="e" * 64,
                expected_version=1,
                reference="test",
                reason="复核",
                cutoff=datetime(2026, 10, 1, tzinfo=UTC),
            )
