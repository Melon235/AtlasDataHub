"""Server-issued session allowlist for API replicas sharing the control database."""

import time
from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, Header, Response

from services.control_plane.auth.jwt_auth import (
    AuthErrorReason,
    JwtAuthError,
    JwtAuthService,
    TokenResponse,
    extract_bearer_token,
)
from services.control_plane.repositories.errors import EntityConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.operations import (
    AccountAuthority,
    AccountSessions,
    SessionEntry,
)
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.transactions import (
    Factory,
    account_key,
    atomic,
    audit,
    identity,
)

Bearer = Annotated[str | None, Header(alias="Authorization")]


def _invalid() -> JwtAuthError:
    return JwtAuthError(
        status_code=401, reason_code=AuthErrorReason.UNAUTHENTICATED, detail="Session is invalid"
    )


class SharedSessions:
    """Only a trusted identity provider calls issue(). No public enrollment of bearer tokens."""

    def __init__(self, factory: Factory, auth: Callable[[], JwtAuthService]) -> None:
        self.factory, self.auth = factory, auth

    def issue(self, principal: Principal) -> TokenResponse:
        auth = self.auth()
        token = auth.issue_user_token(principal)
        _, _, iat, expires = auth.verify_user_session("Bearer " + token.access_token)
        entry = SessionEntry(
            digest=identity(token.access_token),
            expires=expires,
            domains=principal.authorized_domains,
        )

        def publish(tx: ControlPlaneUnitOfWork) -> TokenResponse:
            if not principal.authorized_domains:
                raise AuthorizationDeniedError
            tx.domains.get_domain_epochs(principal.authorized_domains)
            if not all(tx.domains.get_by_id(d).is_active for d in principal.authorized_domains):
                raise AuthorizationDeniedError
            key = account_key(principal)
            # New accounts have disjoint keys. Inserting first avoids a predicate
            # read of an empty index range for every simultaneous first login.
            if tx.records.insert_new(AccountSessions(record_id=key, entries=(entry,))):
                tx.records.add(AccountAuthority(record_id=key, principal=principal))
            else:
                row = tx.records.get(AccountSessions, key)
                authority = tx.records.find(AccountAuthority, key)
                changed = (
                    authority is None or not authority.enabled or authority.principal != principal
                )
                live = () if changed else tuple(e for e in row.entries if e.expires > time.time())
                if iat <= row.min_token_iat or len(live) >= 128:
                    raise EntityConflictError("Session issuance blocked")
                tx.records.save(row.advance(entries=(*live, entry)))
                if authority is None:
                    tx.records.add(AccountAuthority(record_id=key, principal=principal))
                elif changed:
                    tx.records.save(authority.advance(enabled=True, principal=principal))
            audit(tx, principal, "auth_login", principal.authorized_domains)
            return token

        return atomic(self.factory, publish)

    def _current(
        self, tx: ControlPlaneUnitOfWork, authorization: str | None
    ) -> tuple[Principal, AccountSessions, str]:
        p, _, iat, _ = self.auth().verify_user_session(authorization)
        digest = identity(extract_bearer_token(authorization))
        row = tx.records.find(AccountSessions, account_key(p))
        if (
            row is None
            or iat <= row.min_token_iat
            or not any(e.digest == digest and e.expires > time.time() for e in row.entries)
        ):
            raise _invalid()
        return p, row, digest

    def verify_for_dispatch(
        self, tx: ControlPlaneUnitOfWork, authorization: str | None, expected: Principal
    ) -> None:
        if self._current(tx, authorization)[0] != expected:
            raise _invalid()

    def require(self, authorization: Bearer = None) -> Principal:
        # Reject malformed/unsigned credentials before acquiring database resources.
        self.auth().verify_user_session(authorization)
        with self.factory() as tx:
            tx.set_read_only()
            return self._current(tx, authorization)[0]

    def logout(self, authorization: str | None) -> None:
        def apply(tx: ControlPlaneUnitOfWork) -> None:
            p, row, digest = self._current(tx, authorization)
            tx.records.save(
                row.advance(entries=tuple(e for e in row.entries if e.digest != digest))
            )
            audit(tx, p, "auth_logout", p.authorized_domains)

        atomic(self.factory, apply)

    def revoke(self, authorization: str | None, principal_id: str) -> int:
        def apply(tx: ControlPlaneUnitOfWork) -> int:
            actor, _, _ = self._current(tx, authorization)
            if "platform-admin" not in actor.roles:
                raise AuthorizationDeniedError
            row = tx.records.get(AccountSessions, identity(actor.tenant_id, principal_id))
            authority = tx.records.find(AccountAuthority, row.record_id)
            known = {d for e in row.entries for d in e.domains}
            if authority is not None:
                known.update(authority.principal.authorized_domains)
            domains = tuple(sorted(known))
            if not set(domains).issubset(actor.authorized_domains):
                raise AuthorizationDeniedError
            floor = max(int(time.time()), row.min_token_iat)
            # Match login and download lock order, sessions before delegated authority.
            tx.records.save(row.advance(min_token_iat=floor, entries=()))
            if authority is not None:
                tx.records.save(authority.advance(enabled=False))
            for domain in domains:
                tx.domains.bump_domain_epoch(domain)
            audit(tx, actor, "account_token_revoked", domains)
            return floor

        return atomic(self.factory, apply)

    def router(self) -> APIRouter:
        router = APIRouter()

        @router.post("/api/auth/logout", status_code=204)
        def logout(authorization: Bearer = None) -> Response:
            self.logout(authorization)
            return Response(status_code=204)

        @router.post("/api/v1/admin/accounts/{principal_id}/revoke")
        def revoke(principal_id: str, authorization: Bearer = None) -> dict[str, int]:
            return {"min_token_iat": self.revoke(authorization, principal_id)}

        return router
