"""Fixed-name application timings. No clients or payloads in workflow state."""

from contextlib import AbstractContextManager, nullcontext
from contextvars import ContextVar
from typing import Literal, Protocol

Operation = Literal[
    "db.checkout",
    "db.transaction",
    "admission.wait",
    "mcp.data",
    "mcp.documents",
    "model.queue",
    "model.transport",
]


class Observer(Protocol):
    def measure(self, operation: Operation) -> AbstractContextManager[None]: ...


current: ContextVar[Observer | None] = ContextVar("atlas_operation_observer", default=None)


def measure(operation: Operation) -> AbstractContextManager[None]:
    observer = current.get()
    return observer.measure(operation) if observer is not None else nullcontext()
