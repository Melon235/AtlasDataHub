"""Process-local credentials, session revocation and their control-plane audit boundary."""

import hashlib
import hmac
import os
import secrets
import time
from collections import deque
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from threading import Lock, RLock
from uuid import uuid4

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    JwtAuthError,
    JwtAuthService,
    TokenResponse,
)
from services.control_plane.repositories.errors import EntityNotFoundError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import AuditTraceRecord, ClearanceLevel, Principal
from services.control_plane.services.errors import AuthorizationDeniedError

ACCOUNTS = {
    "alice.east": (
        "华东销售分析员",
        ("sales",),
        ClearanceLevel.INTERNAL,
        ("sales-reader", "sales-east", "analyst"),
    ),
    "alice.west": (
        "华西销售分析员",
        ("sales",),
        ClearanceLevel.INTERNAL,
        ("sales-reader", "sales-west", "analyst"),
    ),
    "bob.finance": (
        "财务高级分析员",
        ("finance",),
        ClearanceLevel.CONFIDENTIAL,
        ("finance-reader", "analyst"),
    ),
    "carol.hr": (
        "人力薪酬分析专员",
        ("hr",),
        ClearanceLevel.CONFIDENTIAL,
        ("hr-reader", "analyst"),
    ),
    "admin.gov": (
        "平台治理管理员",
        ("sales", "finance", "hr", "supply_chain", "risk_compliance"),
        ClearanceLevel.RESTRICTED,
        (
            "platform-admin",
            "governance-admin",
            "admin",
            "data_steward",
            "knowledge-steward",
            "sales-reader",
            "finance-reader",
            "hr-reader",
            "supply_chain-reader",
            "risk_compliance-reader",
        ),
    ),
}
UowFactory = Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]]


def _digest(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1, dklen=32)


def portals(p: Principal) -> tuple[str, ...]:
    return (
        ("console", "workspace")
        if {"admin", "governance-admin"}.intersection(p.roles)
        else ("workspace",)
    )


class LoginDenied(Exception):
    def __init__(self, limited: bool) -> None:
        self.limited = limited


# All peers belong to this single loopback host. Bound failed work across source aliases.
_FAILURE_BUDGET = 32
_SESSION_LIMIT = 128


class AccountDirectory:
    def __init__(self, announce: Callable[[str, str], None] | None = None) -> None:
        self._lock = RLock()
        self._credentials: dict[str, tuple[bytes, bytes]] = {}
        self._floor: dict[str, int] = {}
        self._mutation = Lock()
        self._pending: set[str] = set()
        self._sessions: dict[str, dict[str, float]] = {name: {} for name in ACCOUNTS}
        self._last_issued: dict[str, int] = {}
        self._failed_work: dict[str, deque[float]] = {
            name: deque() for name in (*ACCOUNTS, "<unknown>")
        }
        self._login_locks = {name: Lock() for name in (*ACCOUNTS, "<unknown>")}
        self._failures: dict[tuple[str, str], deque[float]] = {}
        self._principals: dict[str, Principal] = {}
        for name, (_display, domains, clearance, roles) in ACCOUNTS.items():
            key = "WORKBENCH_PASSWORD_" + name.upper().replace(".", "_")
            password = os.environ.get(key, secrets.token_urlsafe(18))
            if not password.strip() or len(password.encode()) > 256:
                raise ValueError("Invalid local account password configuration")
            salt = secrets.token_bytes(16)
            self._credentials[name] = salt, _digest(password, salt)
            self._principals[name] = Principal(
                principal_id=name,
                subject=name,
                authorized_domains=domains,
                clearance=clearance,
                roles=roles,
            )
            if announce:
                announce(name, password if key not in os.environ else "使用环境变量 " + key)

    def is_revoked(self, name: str, jti: str, iat: int) -> bool:
        with self._lock:
            if name in self._pending:
                raise JwtAuthError(
                    status_code=503,
                    reason_code=AuthErrorReason.AUTH_MISCONFIGURED,
                    detail="Session update in progress",
                )
            return (
                name not in self._principals
                or self._sessions[name].get(jti, 0) <= time.monotonic()
                or iat <= self._floor.get(name, 0)
            )

    def list_accounts(self) -> list[dict[str, object]]:
        with self._lock:
            return [
                dict(
                    principal_id=name,
                    username=name,
                    display_name=ACCOUNTS[name][0],
                    roles=p.roles,
                    authorized_domains=p.authorized_domains,
                    clearance=p.clearance,
                    allowed_portals=portals(p),
                    min_token_iat=self._floor.get(name, 0),
                    is_active=True,
                )
                for name, p in self._principals.items()
            ]

    @staticmethod
    def _audit(
        uow: ControlPlaneUnitOfWork, name: str, domains: tuple[str, ...], action: str, status: str
    ) -> None:
        trace = uuid4().hex
        uow.audit_traces.append(
            AuditTraceRecord(
                trace_id=trace,
                mcp_session_id="mcp_" + trace,
                principal_id=name,
                effective_domains=domains,
                action=action,
                status_code=status,
                created_at=datetime.now(UTC),
            )
        )

    def login(
        self, ip: str, name: str, password: str, auth: JwtAuthService, factory: UowFactory
    ) -> TokenResponse:
        known = name in self._credentials
        bucket = name if known else "<unknown>"
        admission = self._login_locks[bucket]
        if not admission.acquire(timeout=0.25):
            raise LoginDenied(True)
        try:
            now = time.monotonic()
            work = self._failed_work[bucket]
            while work and work[0] <= now - 60:
                work.popleft()
            if len(work) >= _FAILURE_BUDGET:
                raise LoginDenied(True)
            key = (ip, bucket)
            with self._lock:
                self._failures = {k: q for k, q in self._failures.items() if q[-1] > now - 60}
                failures = deque(self._failures.get(key, ()))
            # A full bucket stays locked for 60 seconds after the fifth failure.
            while 0 < len(failures) < 5 and failures[0] <= now - 60:
                failures.popleft()
            limited = len(failures) >= 5
            salt, stored = self._credentials.get(name, self._credentials["alice.east"])
            valid = not limited and hmac.compare_digest(_digest(password, salt), stored) and known
            if not valid:
                work.append(now)
                if not limited:
                    failures.append(now)
                with self._lock:
                    self._failures[key] = failures
                with factory() as u:
                    self._audit(
                        u,
                        name if known else "unknown",
                        self._principals[name].authorized_domains if known else (),
                        "auth_login",
                        "LOGIN_FAILED",
                    )
                    u.commit()
                raise LoginDenied(len(failures) >= 5)

            return self._issue(name, key, auth, factory)
        finally:
            admission.release()

    def _issue(
        self, name: str, key: tuple[str, str], auth: JwtAuthService, factory: UowFactory
    ) -> TokenResponse:
        for attempt in range(2):
            with self._lock:
                instant = time.time()
                wait = self._floor.get(name, 0) + 1 - instant
                if wait <= 0 and name not in self._pending:
                    sessions = self._sessions[name]
                    tick = time.monotonic()
                    for jti in tuple(sessions):
                        if sessions[jti] <= tick:
                            del sessions[jti]
                    if len(sessions) >= _SESSION_LIMIT:
                        raise LoginDenied(True)
                    issued = auth.issue_user_token(
                        self._principals[name], now=datetime.fromtimestamp(instant, UTC)
                    )
                    _, jti, iat, _ = auth.verify_user_session("Bearer " + issued.access_token)
                    sessions[jti] = tick + issued.expires_in + auth.config.clock_skew_leeway_seconds
                    self._last_issued[name] = max(iat, self._last_issued.get(name, 0))
                    self._failures.pop(key, None)
                    break
            if attempt or not 0 < wait <= 1:
                raise JwtAuthError(
                    status_code=503,
                    reason_code=AuthErrorReason.AUTH_MISCONFIGURED,
                    detail="Session issuance unavailable",
                )
            time.sleep(wait)
        try:
            with factory() as u:
                self._audit(u, name, self._principals[name].authorized_domains, "auth_login", "OK")
                u.commit()
            if self.is_revoked(name, jti, iat):
                raise JwtAuthError(
                    status_code=401,
                    reason_code=AuthErrorReason.UNAUTHENTICATED,
                    detail="Session is invalid",
                )
            return issued
        except BaseException:
            with self._lock:
                self._sessions[name].pop(jti, None)
            raise

    def logout(self, authorization: str | None, auth: JwtAuthService, factory: UowFactory) -> None:
        with self._lock:
            p, jti, _, _ = auth.verify_user_session(authorization, self.is_revoked)
            del self._sessions[p.principal_id][jti]
        # Once the user has surrendered this session, an audit outage cannot revive it.
        with factory() as u:
            self._audit(u, p.principal_id, p.authorized_domains, "auth_logout", "OK")
            u.commit()

    def revoke(
        self, authorization: str | None, auth: JwtAuthService, target: str, factory: UowFactory
    ) -> int:
        with self._mutation:
            actor = auth.verify_user_bearer_token(authorization, self.is_revoked)
            if "console" not in portals(actor):
                raise AuthorizationDeniedError
            if target not in self._principals:
                raise EntityNotFoundError
            domains = self._principals[target].authorized_domains
            with self._lock:
                self._pending.add(target)
            try:
                with factory() as u:
                    for domain in sorted(domains):
                        u.domains.bump_domain_epoch(domain)
                    self._audit(u, actor.principal_id, domains, "account_token_revoked", "OK")
                    u.commit()
                with self._lock:
                    self._sessions[target].clear()
                    self._floor[target] = max(
                        int(time.time()),
                        self._floor.get(target, 0),
                        self._last_issued.get(target, 0),
                    )
                    return self._floor[target]
            finally:
                with self._lock:
                    self._pending.discard(target)
