"""Standalone worker. Each tick has short, independent transaction boundaries."""

import argparse
import logging
import signal
from threading import Event

from services.control_plane.database import control_uow
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.services.export_retention import purge_expired
from services.control_plane.services.jobs import JobService, LeaseLost
from services.control_plane.services.quota import QuotaService
from services.control_plane.services.report_schedule import SubscriptionScheduler


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Dispatch and consume at most one job.")
    parser.add_argument("--lane", choices=("all", "critical", "notifications"), default="all")
    args = parser.parse_args()
    jobs = JobService(control_uow, lane=args.lane)
    quota = QuotaService(control_uow)
    scheduler = SubscriptionScheduler(control_uow)
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    while not stop.is_set():
        try:
            swept = args.lane != "notifications" and quota.reap_one()
            scheduled = args.lane != "critical" and scheduler.tick()
            purged = args.lane != "notifications" and purge_expired(control_uow)
            active = jobs.tick() or swept or scheduled or purged
        except LeaseLost:
            logging.warning("Worker lease expired or task cancelled")
            active = False
        except PersistenceError:
            logging.error("Control transaction could not be confirmed. Check durable state.")
            if args.once:
                return 1
            stop.wait(2)
            continue
        if args.once:
            return 0
        if not active:
            stop.wait(0.5)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
