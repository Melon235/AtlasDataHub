"""Run the identical monthly validation from one audited Git commit."""

import argparse

from scripts.compare_settlement import BEFORE_BATCH
from scripts.run_settlement_baseline import ROOT, run, snapshot

AFTER_BATCH = "fece0e46427715acd1f356983c62e037088f1f3c"
FIXTURES = (
    "tests/stage17/quarter.py",
    "tests/stage17/volume.py",
    "tests/integration/test_delivery_volume.py",
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=int, choices=(17, 18))
    parser.add_argument("--orders", type=int, default=1003, help="Orders per month")
    args = parser.parse_args()
    if not 1001 <= args.orders <= 1_000_000:
        parser.error("Expected 1001..1000000 orders per month")
    revision = {17: BEFORE_BATCH, 18: AFTER_BATCH}[args.stage]
    # Run each release in isolation. Never transplant current application code.
    with snapshot(revision, ()) as work:
        for fixture in FIXTURES:
            if (work / fixture).read_bytes() != (ROOT / fixture).read_bytes():
                raise ValueError("Quarter workload differs from the audited release")
        print(
            f"release stage={args.stage} revision={revision} orders_per_month={args.orders}",
            flush=True,
        )
        run(work, "quarter_delivery", ATLAS_TEST_PERIOD_ORDERS=str(args.orders))


if __name__ == "__main__":
    main()
