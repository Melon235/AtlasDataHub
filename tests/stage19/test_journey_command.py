from pathlib import Path

import pytest

from scripts.run_finance_journey import checked
from scripts.run_workbench import executable_path
from tests.stage19.journal import SalesMonth

OUTPUT = """journey orders=2 actors=13 worker_max_parts=4
journey approvals=3 grant=ACTIVE before_cents=20000
journey ticket=RESOLVED versions=2 corrected_cents=18000
journey acknowledged=1 exported=2 file_verified=1
journey loaded=2 unresolved=2 pages=1
journey source=ERP missing=1 early_seal=409 replay=1 accepted=1 events=2
journey source=BANK missing=1 early_seal=409 replay=1 accepted=1 events=2
journey posted=4 commits=2 posting_s=0.1 net_cents=18000 differences=2 unreviewed_close=409
journey approved=2 self_review=403 stale_close=409 closed_cents=18000 revisions=1 next_period_cents=50
journey revoke=OK reports=403 files=403 ledger=403 receipt=403 model_calls=1
journey receipts=2 late_events=1 independently_checked_s=0.07
journey verified_orders=2 verified_events=4 total_s=1.500"""


def test_journey_summary_requires_independent_checks_and_both_sources() -> None:
    month = SalesMonth(2)
    assert checked(month, 4, OUTPUT) == (0.1, 1.5)
    for word in (
        "receipts=2",
        "file_verified=1",
        "before_cents=20000",
        "approvals=3",
        "corrected_cents=18000",
        "posted=4",
        "independently_checked_s=0.07",
        "files=403",
        "receipt=403",
        "verified_orders=2",
        "revoke=OK",
        "actors=13",
        "source=ERP",
        "closed_cents=18000",
        "self_review=403",
        "late_events=1",
        "next_period_cents=50",
        "posting_s=0.1",
    ):
        with pytest.raises(ValueError):
            checked(month, 4, OUTPUT.replace(word, ""))
    with pytest.raises(ValueError):
        checked(month, 4, OUTPUT.replace("commits=2", "commits=1"))
    with pytest.raises(ValueError):
        checked(month, 4, OUTPUT + "\njourney reports=403")
    with pytest.raises(ValueError):
        checked(month, 4, OUTPUT + "\n" + OUTPUT)
    with pytest.raises(ValueError):
        checked(month, 4, OUTPUT.replace("total_s=1.500", "total_s=inf"))


def test_workbench_cli_is_selected_by_configuration_then_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Discovery only. Do not start subprocesses here.
    local = tmp_path / "atlasrag"
    local.write_text("#!/bin/sh\n")
    local.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.delenv("ATLASRAG_EXECUTABLE", raising=False)
    assert executable_path() == str(local)
    monkeypatch.setenv("ATLASRAG_EXECUTABLE", str(tmp_path / "missing"))
    with pytest.raises(RuntimeError, match="ATLASRAG_EXECUTABLE"):
        executable_path()
