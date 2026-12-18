"""Test-only subprocess. Interrupt a real export UoW without unwinding its connection."""

import asyncio
import os
import sys
from unittest.mock import patch

from services.control_plane.export_worker import _run
from services.control_plane.repositories.uow import PostgresControlPlaneUnitOfWork as UoW
from services.control_plane.schemas.exports import Export

BEFORE_COMMIT = 81
AFTER_COMMIT = 82


def interrupt(ref: str, target: str, moment: str) -> int:
    if target not in ("WRITING", "READY") or moment not in ("before", "after"):
        raise ValueError("Unknown interruption point")
    commit = UoW.commit

    def boundary(tx: UoW) -> None:
        # The parent only starts us in QUEUED or VERIFYING. The new state first
        # becomes visible to this transaction when the requested write is complete.
        if tx.records.get(Export, ref).state != target:
            commit(tx)
            return
        if moment == "before":
            os._exit(BEFORE_COMMIT)
        commit(tx)
        # PostgreSQL acknowledged COMMIT. Do not let the job loop see the return.
        os._exit(AFTER_COMMIT)

    with patch.object(UoW, "commit", boundary):
        return asyncio.run(_run(once=True))


if __name__ == "__main__":
    raise SystemExit(interrupt(*sys.argv[1:]))
