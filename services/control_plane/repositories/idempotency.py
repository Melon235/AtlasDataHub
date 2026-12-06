"""Private, version-independent response envelope stored with the immutable audit row."""

from typing import Any

from pydantic import Field, ValidationError

from services.control_plane.repositories.errors import IdempotencyConflictError
from services.control_plane.schemas.contracts import FrozenContractModel


class IdempotencyRecord(FrozenContractModel):
    trace_id: str = Field(pattern=r"^[A-Za-z0-9_-]{8,96}$")
    principal_id: str = Field(min_length=1)
    action: str = Field(min_length=1)
    request_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    response_entity: dict[str, Any]


def checked_record(
    value: object, trace_id: str, principal_id: str, action: str
) -> IdempotencyRecord:
    try:
        record = IdempotencyRecord.model_validate(value)
    except ValidationError as exc:
        raise IdempotencyConflictError from exc
    if (record.trace_id, record.principal_id, record.action) != (trace_id, principal_id, action):
        raise IdempotencyConflictError
    return record
