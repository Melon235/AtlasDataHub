"""Typed failures shared by the control plane persistence adapters."""


class PersistenceError(RuntimeError):
    """A persistence operation could not safely complete."""


class PersistenceNotConfiguredError(PersistenceError):
    """No control-plane connection was configured."""


class EntityNotFoundError(PersistenceError):
    """A required entity or referenced parent is missing."""


class EntityConflictError(PersistenceError):
    """A uniqueness constraint or concurrent write prevents publication."""


class MissingDomainEpochError(PersistenceError):
    """A requested domain has no valid authoritative epoch."""


class TransactionRequiredError(PersistenceError):
    """This operation requires a live, caller-owned transaction."""


class ConcurrentWriteConflictError(EntityConflictError):
    """A fresh transaction can retry this serialization or deadlock failure."""


class IdempotencyConflictError(EntityConflictError):
    """A trace cannot authenticate this replay."""


class ConnectionBudgetExhausted(PersistenceError):
    """The bounded control-plane connection queue could not admit this request."""
