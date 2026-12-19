"""Compute a declaration from the issuer's own ordered JSONL file, one batch per line."""

import argparse
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import BinaryIO

from pydantic import ValidationError

from services.control_plane.schemas.deliveries import MAX_PARTS, Declaration, PartStamp
from services.control_plane.schemas.finance import SettlementBatch, Source
from services.control_plane.services.delivery_digest import fold, stamp
from services.control_plane.services.errors import ScopeValidationError

WIRE_LIMIT = 64 * 1024


def build(
    stream: BinaryIO,
    *,
    source: Source,
    period: str,
    edition_id: str,
    expected_version: int,
    reference: str,
    cutoff: datetime,
    reason: str,
    revision: int = 1,
    previous: str | None = None,
) -> Declaration:
    count = 0

    def stamps() -> Iterator[PartStamp]:
        nonlocal count
        while line := stream.readline(WIRE_LIMIT + 2):
            count += 1
            payload = line.removesuffix(b"\n").removesuffix(b"\r")
            if count > MAX_PARTS or not 1 <= len(payload) <= WIRE_LIMIT:
                raise ValueError("Batch out of bounds")
            batch = SettlementBatch.model_validate_json(payload)
            if batch.source != source:
                raise ValueError("Unexpected source")
            yield stamp(count, batch)

    digest, totals = fold(stamps())
    return Declaration(
        source=source,
        period=period,
        edition_id=edition_id,
        expected_version=expected_version,
        reference=reference,
        cutoff=cutoff,
        reason=reason,
        revision=revision,
        previous=previous,
        parts=count,
        expected=totals,
        digest=digest,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--source", required=True, choices=("ERP", "BANK"))
    parser.add_argument("--period", required=True)
    parser.add_argument("--edition-id", required=True)
    parser.add_argument("--expected-version", required=True, type=int)
    parser.add_argument("--reference", required=True)
    parser.add_argument("--cutoff", required=True, type=datetime.fromisoformat)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--revision", type=int, default=1)
    parser.add_argument("--previous")
    args = parser.parse_args()
    try:
        with args.file.open("rb") as stream:
            plan = build(
                stream,
                source=args.source,
                period=args.period,
                edition_id=args.edition_id,
                expected_version=args.expected_version,
                reference=args.reference,
                cutoff=args.cutoff,
                reason=args.reason,
                revision=args.revision,
                previous=args.previous,
            )
    except (OSError, ValueError, ValidationError, ScopeValidationError):
        parser.error("Invalid settlement file or declaration. No data was sent.")
    print(plan.model_dump_json())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
