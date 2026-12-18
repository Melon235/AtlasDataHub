"""Authorization and scope errors shared by governance and domain services."""

from services.control_plane.schemas.contracts import AuditTraceRecord


class AuthorizationDeniedError(Exception):
    pass


class ReportBlocked(AuthorizationDeniedError):
    def __init__(self, record: AuditTraceRecord) -> None:
        self.record = record


class ScopeValidationError(Exception):
    pass
