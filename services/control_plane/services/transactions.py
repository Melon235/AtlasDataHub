"""Shared short transactions. Operations may be replayed and must have no external effects."""

import hashlib
import json
import random
import time
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from typing import TypeVar
from uuid import uuid4

from services.control_plane.repositories.errors import ConcurrentWriteConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import AuditTraceRecord, Principal

Factory = Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]]
T = TypeVar("T")


def atomic(factory: Factory, operation: Callable[[ControlPlaneUnitOfWork], T]) -> T:
    for attempt in range(12):
        try:
            with factory() as tx:
                result = operation(tx)
                tx.commit()
                return result
        except ConcurrentWriteConflictError:
            if attempt == 11:
                raise
            time.sleep(random.uniform(0, min(0.05, 0.001 * 2**attempt)))
    raise AssertionError


def identity(*parts: object) -> str:
    return hashlib.sha256(
        json.dumps(parts, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def account_key(p: Principal) -> str:
    return identity(p.tenant_id, p.principal_id)


def audit(
    tx: ControlPlaneUnitOfWork,
    p: Principal,
    action: str,
    domains: tuple[str, ...],
    status: str = "OK",
    *,
    trace: str | None = None,
) -> str:
    key = trace or uuid4().hex
    tx.audit_traces.append(
        AuditTraceRecord(
            trace_id=key,
            mcp_session_id="mcp_" + key,
            principal_id=p.principal_id,
            action=action,
            effective_domains=domains,
            status_code=status,
            created_at=datetime.now(UTC),
        )
    )
    return key
