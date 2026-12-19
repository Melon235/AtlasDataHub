"""Dedicated settlement consumer. PostgreSQL releases uncommitted claims on exit."""

import argparse
import logging
import os
import signal
from threading import Event

from services.control_plane.database import ControlPool
from services.control_plane.repositories.errors import PersistenceError
from services.control_plane.services.capacity import CapacityExceeded
from services.control_plane.services.delivery_work import DeliveryWorker


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--max-parts", type=int, choices=(1, 2, 3, 4), default=4)
    parser.add_argument("--admission", choices=("tenant", "book"), default="tenant")
    args = parser.parse_args()
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    pool = ControlPool(os.environ["CONTROL_PLANE_POSTGRES_DSN"], size=1)
    worker = DeliveryWorker(pool.uow, max_parts=args.max_parts, admission=args.admission)
    pool.open()
    try:
        while not stop.is_set():
            try:
                active = worker.tick()
            except (PersistenceError, CapacityExceeded):
                logging.error("Delivery transaction not confirmed. Check the durable cursor.")
                if args.once:
                    return 1
                stop.wait(2)
                continue
            if args.once:
                return 0
            if not active:
                stop.wait(0.5)
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
