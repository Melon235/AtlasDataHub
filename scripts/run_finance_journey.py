"""Replay a complete month-end case with local, temporary services."""

import argparse
import math
import statistics

from scripts.run_settlement_baseline import ROOT, run
from tests.stage19.journal import SalesMonth


def one(month: SalesMonth, limit: int) -> tuple[float, float]:
    print(f"开始核对 {month.orders:,} 笔合成订单，每个入账事务最多处理 {limit} 批。", flush=True)
    output = run(
        ROOT,
        "finance_journey",
        capture=True,
        ATLAS_TEST_JOURNEY_ORDERS=str(month.orders),
        ATLAS_TEST_JOURNEY_PARTS=str(limit),
    )
    return checked(month, limit, output)


def checked(month: SalesMonth, limit: int, output: str) -> tuple[float, float]:
    rows = [s.removeprefix("journey ") for s in output.splitlines() if s.startswith("journey ")]
    sources = [line for line in rows if line.startswith("source=")]
    if sorted(sources) != [
        f"source={s} missing=1 early_seal=409 replay=1 accepted={month.parts} events={month.orders}"
        for s in ("BANK", "ERP")
    ]:
        raise ValueError("Incomplete or repeated source")
    details: dict[str, str] = {}
    for line in rows:
        if line.startswith("source="):
            continue
        for item in line.split():
            key, sep, value = item.partition("=")
            if not sep or not value or key in details:
                raise ValueError("Missing or repeated result field")
            details[key] = value
    expected = {
        "orders": month.orders,
        "actors": 13,
        "worker_max_parts": limit,
        "approvals": 3,
        "grant": "ACTIVE",
        "before_cents": month.gross,
        "ticket": "RESOLVED",
        "versions": 2,
        "corrected_cents": month.net,
        "acknowledged": 1,
        "exported": month.orders,
        "file_verified": 1,
        "loaded": month.orders,
        "unresolved": month.orders,
        "pages": month.pages,
        "posted": 2 * month.orders,
        "net_cents": month.net,
        "differences": 2,
        "unreviewed_close": 409,
        "approved": 2,
        "self_review": 403,
        "stale_close": 409,
        "closed_cents": month.net,
        "revisions": 1,
        "next_period_cents": 50,
        "revoke": "OK",
        "reports": 403,
        "files": 403,
        "ledger": 403,
        "receipt": 403,
        "model_calls": 1,
        "receipts": 2 * month.parts,
        "late_events": 1,
        "verified_orders": month.orders,
        "verified_events": month.orders * 2,
    }
    if any(details.get(key) != str(value) for key, value in expected.items()):
        raise ValueError("Incomplete journey")
    commits = int(details.get("commits", "0"))
    if not 2 * math.ceil(month.parts / limit) <= commits <= 2 * month.parts:
        raise ValueError("Commit count does not match the per-source limit")
    times = float(details.get("posting_s", "nan")), float(details.get("total_s", "nan"))
    verification = float(details.get("independently_checked_s", "nan"))
    if not (
        all(math.isfinite(t) and t >= 0 for t in (*times, verification)) and times[0] <= times[1]
    ):
        raise ValueError("Invalid measurement")
    for row in rows:
        print("  " + row)
    print(
        f"核验通过。独立复核了 2 笔互相抵消的差异，关账金额为 {month.net:,} 分，下一期结转 50 分。"
    )
    return times


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=10003)
    parser.add_argument("--compare", action="store_true")
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 6))
    args = parser.parse_args()
    month = SalesMonth(args.orders)
    if not args.compare:
        one(month, 4)
        return
    results: dict[int, list[tuple[float, float]]] = {1: [], 4: []}
    for run_number in range(args.rounds):
        for limit in (1, 4) if run_number % 2 == 0 else (4, 1):
            results[limit].append(one(month, limit))
    for limit, trials in results.items():
        posting = statistics.median(t[0] for t in trials)
        end_to_end = statistics.median(t[1] for t in trials)
        print(
            f"comparison limit={limit} trials={len(trials)} median_posting_s={posting:.3f} median_journey_s={end_to_end:.3f}"
        )


if __name__ == "__main__":
    main()
