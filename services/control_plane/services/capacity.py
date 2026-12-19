"""Bound waiters before opening a transaction. Each admitted operation releases one slot."""

from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from threading import Event, Lock
from time import monotonic

from services.instrumentation import measure


class CapacityExceeded(RuntimeError):
    pass


class Capacity:
    def __init__(self, slots: int, *, wait_seconds: float = 10.0, queue_limit: int = 128) -> None:
        if not 1 <= slots <= 64 or not 0 < wait_seconds <= 30 or not 0 <= queue_limit <= 512:
            raise ValueError("Invalid admission bounds")
        self.slots = slots
        self.queue_limit = queue_limit
        self.wait_seconds = wait_seconds
        self._waiting: deque[Event] = deque()
        self._lock = Lock()
        self.active = 0
        self.peak = 0
        self.rejected = 0
        self.wait_seconds_total = 0.0

    def _handoff(self) -> None:
        if self._waiting:
            self._waiting.popleft().set()
        else:
            self.active -= 1

    def _acquire(self) -> None:
        start = monotonic()
        event = None
        with self._lock:
            if self.active < self.slots:
                self.active += 1
                self.peak = max(self.peak, self.active)
            elif len(self._waiting) < self.queue_limit:
                event = Event()
                self._waiting.append(event)
            else:
                self.rejected += 1
                raise CapacityExceeded
        if event is not None:
            try:
                if not event.wait(timeout=self.wait_seconds):
                    raise CapacityExceeded
            except BaseException:
                with self._lock:
                    if event.is_set():
                        self._handoff()
                    else:
                        self._waiting.remove(event)
                    self.rejected += 1
                raise
        with self._lock:
            self.wait_seconds_total += monotonic() - start

    @contextmanager
    def admit(self) -> Iterator[None]:
        with measure("admission.wait"):
            self._acquire()
        try:
            yield
        finally:
            with self._lock:
                self._handoff()
