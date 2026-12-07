"""Zero-trust JWT authentication, FastAPI dependencies, and internal MCP token minting.

Enforces AUTH-01 through AUTH-04 Fail-Closed invariants:
- AUTH-01: Missing, malformed, expired, tampered, alg='none', or weak-secret tokens fail closed.
- AUTH-02: Strict `(iss, aud, token_use)` isolation prevents cross-audience token confusion.
- AUTH-03: Demo endpoint gated by explicit flag; empty domain grants fail closed.
- AUTH-04: Short-lived internal MCP tokens (`TTL <= 300s`) bind `mcp_session_id = f"mcp_{trace_id}"`.
"""

import hmac
import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import uuid4

import jwt
from fastapi import Header
from pydantic import BeforeValidator, Field, ValidationError, model_validator

from services.control_plane.schemas.contracts import (
    ClearanceLevel,
    DomainSlug,
    FrozenContractModel,
    McpSessionId,
    McpTargetAudience,
    McpTraceCorrelation,
    NonBlankStr,
    Principal,
    PrincipalType,
)

MIN_SIGNING_SECRET_BYTES = 32
_EXAMPLE_SIGNING_SECRET = "change_me_to_at_least_32_bytes_internal_jwt_signing_secret"
PINNED_JWT_ALGORITHM = "HS256"

InternalMcpAudienceLiteral = Literal[McpTargetAudience.DATA_MCP, McpTargetAudience.RAG_MCP]


def _ensure_ordered_tuple(value: object) -> object:
    if not isinstance(value, (list, tuple)):
        raise ValueError("expected a list or tuple")
    return value


class AuthErrorReason(StrEnum):
    """Deterministic machine-readable authentication/authorization failure codes."""

    UNAUTHENTICATED = "UNAUTHENTICATED"
    AUTHORIZATION_DENIED = "AUTHORIZATION_DENIED"
    DEMO_AUTH_DISABLED = "DEMO_AUTH_DISABLED"
    AUTH_MISCONFIGURED = "AUTH_MISCONFIGURED"


class TokenUse(StrEnum):
    """Explicit token purpose claim preventing user vs internal-service token confusion."""

    USER_ACCESS = "user_access"
    INTERNAL_MCP = "internal_mcp"


class JwtAuthError(Exception):
    """Typed Fail-Closed authentication or authorization exception."""

    def __init__(
        self,
        *,
        status_code: int,
        reason_code: AuthErrorReason,
        detail: str,
    ) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.reason_code = reason_code
        self.detail = detail


class JwtAuthConfig(FrozenContractModel):
    """Immutable configuration for Control Plane & MCP JWT signing/verification."""

    signing_secret: str = Field(repr=False)
    issuer: NonBlankStr = "atlas-control-plane"
    demo_mode_enabled: bool = False
    user_token_ttl_seconds: int = Field(default=900, ge=60, le=3600)
    internal_mcp_ttl_seconds: int = Field(default=60, ge=5, le=300)
    clock_skew_leeway_seconds: int = Field(default=0, ge=0, le=30)

    @model_validator(mode="after")
    def _validate_secret_entropy(self) -> "JwtAuthConfig":
        configured = self.signing_secret.strip()
        if configured == _EXAMPLE_SIGNING_SECRET:
            raise ValueError("JWT signing_secret requires a deployment-specific key")
        secret_bytes = configured.encode("utf-8")
        if len(secret_bytes) < MIN_SIGNING_SECRET_BYTES:
            raise ValueError(
                f"JWT signing_secret must be at least {MIN_SIGNING_SECRET_BYTES} UTF-8 bytes"
            )
        return self

    def require_separate_key(self, other: bytes | None) -> None:
        if other is not None and hmac.compare_digest(self.signing_secret.encode("utf-8"), other):
            raise JwtAuthError(
                status_code=503,
                reason_code=AuthErrorReason.AUTH_MISCONFIGURED,
                detail="Service keys must be independent",
            )

    @classmethod
    def from_env(cls) -> "JwtAuthConfig":
        """Load configuration from environment variables with Fail-Closed validation."""
        raw_secret = os.environ.get("ATLAS_JWT_SECRET", "")
        issuer = os.environ.get("ATLAS_JWT_ISSUER", "atlas-control-plane")
        raw_demo = os.environ.get("ATLAS_DEMO_AUTH_ENABLED", "false").strip().lower()
        demo_enabled = raw_demo in {"1", "true", "yes"}
        try:
            return cls(
                signing_secret=raw_secret,
                issuer=issuer,
                demo_mode_enabled=demo_enabled,
            )
        except ValidationError as exc:
            raise JwtAuthError(
                status_code=503,
                reason_code=AuthErrorReason.AUTH_MISCONFIGURED,
                detail="Server JWT authentication is not configured with a valid >=32-byte secret",
            ) from exc


class DemoTokenRequest(FrozenContractModel):
    """Bounded demo token issuance payload for local/dev evaluation."""

    principal_id: NonBlankStr = "demo_analyst"
    subject: NonBlankStr = "demo.analyst@atlas.local"
    roles: Annotated[tuple[NonBlankStr, ...], BeforeValidator(_ensure_ordered_tuple)] = ("analyst",)
    authorized_domains: Annotated[
        tuple[DomainSlug, ...], BeforeValidator(_ensure_ordered_tuple)
    ] = ("finance",)
    clearance: ClearanceLevel = ClearanceLevel.INTERNAL
    tenant_id: NonBlankStr | None = None


class TokenResponse(FrozenContractModel):
    """Issued user Bearer access token envelope."""

    access_token: NonBlankStr
    token_type: Literal["Bearer"] = "Bearer"
    expires_in: int = Field(ge=1)
    audience: McpTargetAudience
    principal: Principal


class InternalMcpTokenRequest(FrozenContractModel):
    """Control Plane request body to mint a downstream MCP internal service token."""

    target_audience: InternalMcpAudienceLiteral
    trace_id: NonBlankStr
    ttl_seconds: int | None = Field(default=None, ge=5, le=300)


class InternalMcpTokenBundle(FrozenContractModel):
    """Short-lived internal MCP JWT paired with bound `mcp_{trace_id}` session identity."""

    access_token: NonBlankStr
    token_type: Literal["Bearer"] = "Bearer"
    expires_in: int = Field(ge=1, le=300)
    target_audience: InternalMcpAudienceLiteral
    trace_id: NonBlankStr
    mcp_session_id: McpSessionId


class VerifiedMcpCallContext(FrozenContractModel):
    """Authenticated caller context injected into downstream MCP request execution."""

    principal: Principal
    audience: InternalMcpAudienceLiteral
    issuer: NonBlankStr
    jti: NonBlankStr
    trace_id: NonBlankStr
    mcp_session_id: McpSessionId


def extract_bearer_token(authorization: str | None) -> str:
    """Strictly parse RFC 6750 `Authorization: Bearer <token>` header."""
    if authorization is None or not authorization.strip():
        raise JwtAuthError(
            status_code=401,
            reason_code=AuthErrorReason.UNAUTHENTICATED,
            detail="Missing Authorization header",
        )
    if not authorization.startswith("Bearer "):
        raise JwtAuthError(
            status_code=401,
            reason_code=AuthErrorReason.UNAUTHENTICATED,
            detail="Authorization header must use Bearer scheme",
        )
    raw_token = authorization.removeprefix("Bearer ")
    if not raw_token or any(ch.isspace() for ch in raw_token):
        raise JwtAuthError(
            status_code=401,
            reason_code=AuthErrorReason.UNAUTHENTICATED,
            detail="Malformed Bearer token",
        )
    return raw_token


class JwtAuthService:
    """Stateless HS256 JWT issuer and Fail-Closed verifier."""

    def __init__(self, config: JwtAuthConfig) -> None:
        self._config = config

    @property
    def config(self) -> JwtAuthConfig:
        return self._config

    def issue_demo_token(
        self,
        request: DemoTokenRequest,
        *,
        now: datetime | None = None,
    ) -> TokenResponse:
        """Mint a user access JWT when demo mode is explicitly enabled."""
        if not self._config.demo_mode_enabled:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.DEMO_AUTH_DISABLED,
                detail="Demo token issuance is disabled in current environment",
            )
        principal = Principal(
            principal_id=request.principal_id,
            subject=request.subject,
            roles=request.roles,
            authorized_domains=request.authorized_domains,
            clearance=request.clearance,
            principal_type=PrincipalType.HUMAN_USER,
            tenant_id=request.tenant_id,
        )
        return self.issue_user_token(principal, now=now)

    def issue_user_token(
        self, principal: Principal, *, now: datetime | None = None
    ) -> TokenResponse:
        """Sign a principal already selected by the trusted host."""
        if not principal.authorized_domains:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Principal must hold at least one authorized domain",
            )

        issued_at = now or datetime.now(UTC)
        ttl = self._config.user_token_ttl_seconds
        expires_at = issued_at + timedelta(seconds=ttl)

        claims: dict[str, Any] = {
            "iss": self._config.issuer,
            "aud": McpTargetAudience.CONTROL_PLANE.value,
            "sub": principal.subject,
            "jti": uuid4().hex,
            "iat": int(issued_at.timestamp()),
            "nbf": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
            "token_use": TokenUse.USER_ACCESS.value,
            "principal_id": principal.principal_id,
            "roles": list(principal.roles),
            "authorized_domains": list(principal.authorized_domains),
            "clearance": principal.clearance.value,
            "principal_type": principal.principal_type.value,
            "tenant_id": principal.tenant_id,
        }
        encoded = jwt.encode(
            claims,
            self._config.signing_secret,
            algorithm=PINNED_JWT_ALGORITHM,
        )
        return TokenResponse(
            access_token=encoded,
            expires_in=ttl,
            audience=McpTargetAudience.CONTROL_PLANE,
            principal=principal,
        )

    def mint_internal_mcp_token(
        self,
        *,
        principal: Principal,
        target_audience: InternalMcpAudienceLiteral,
        trace_id: str,
        ttl_seconds: int | None = None,
        now: datetime | None = None,
    ) -> InternalMcpTokenBundle:
        """Mint a short-lived internal JWT scoped to `atlas-data-mcp` or `atlas-rag-mcp`."""
        if not principal.authorized_domains:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Cannot mint internal MCP token for Principal with empty authorized_domains",
            )
        try:
            correlation = McpTraceCorrelation.from_trace_id(trace_id)
        except (ValidationError, ValueError) as exc:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail=f"Invalid trace_id for MCP session binding: {exc}",
            ) from exc

        ttl = ttl_seconds if ttl_seconds is not None else self._config.internal_mcp_ttl_seconds
        if ttl < 5 or ttl > 300:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Internal MCP token TTL must be bounded between 5 and 300 seconds",
            )

        issued_at = now or datetime.now(UTC)
        expires_at = issued_at + timedelta(seconds=ttl)
        claims: dict[str, Any] = {
            "iss": self._config.issuer,
            "aud": target_audience.value,
            "sub": principal.subject,
            "jti": uuid4().hex,
            "iat": int(issued_at.timestamp()),
            "nbf": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
            "token_use": TokenUse.INTERNAL_MCP.value,
            "trace_id": correlation.correlation_id,
            "mcp_session_id": correlation.mcp_session_id,
            "principal_id": principal.principal_id,
            "roles": list(principal.roles),
            "authorized_domains": list(principal.authorized_domains),
            "clearance": principal.clearance.value,
            "principal_type": principal.principal_type.value,
            "tenant_id": principal.tenant_id,
        }
        encoded = jwt.encode(
            claims,
            self._config.signing_secret,
            algorithm=PINNED_JWT_ALGORITHM,
        )
        return InternalMcpTokenBundle(
            access_token=encoded,
            expires_in=ttl,
            target_audience=target_audience,
            trace_id=correlation.correlation_id,
            mcp_session_id=correlation.mcp_session_id,
        )

    def _decode_and_verify_signature(self, raw_token: str) -> dict[str, Any]:
        """Verify cryptographic HS256 signature, temporal claims, and issuer."""
        try:
            unverified_header = jwt.get_unverified_header(raw_token)
        except jwt.PyJWTError as exc:
            raise JwtAuthError(
                status_code=401,
                reason_code=AuthErrorReason.UNAUTHENTICATED,
                detail="Malformed JWT header",
            ) from exc

        if unverified_header.get("alg") != PINNED_JWT_ALGORITHM:
            raise JwtAuthError(
                status_code=401,
                reason_code=AuthErrorReason.UNAUTHENTICATED,
                detail=f"Unsupported or insecure JWT algorithm; require {PINNED_JWT_ALGORITHM}",
            )

        try:
            decoded: dict[str, Any] = jwt.decode(
                raw_token,
                self._config.signing_secret,
                algorithms=[PINNED_JWT_ALGORITHM],
                issuer=self._config.issuer,
                leeway=self._config.clock_skew_leeway_seconds,
                options={
                    "require": [
                        "iss",
                        "aud",
                        "sub",
                        "jti",
                        "iat",
                        "nbf",
                        "exp",
                        "token_use",
                        "principal_id",
                        "authorized_domains",
                        "clearance",
                    ],
                    "verify_signature": True,
                    "verify_exp": True,
                    "verify_nbf": True,
                    "verify_iat": True,
                    "verify_iss": True,
                    "verify_aud": False,
                },
            )
        except jwt.PyJWTError as exc:
            raise JwtAuthError(
                status_code=401,
                reason_code=AuthErrorReason.UNAUTHENTICATED,
                detail="Invalid, expired, or untrusted Bearer token",
            ) from exc

        return decoded

    @staticmethod
    def _parse_principal_from_claims(claims: dict[str, Any]) -> Principal:
        try:
            principal = Principal(
                principal_id=claims["principal_id"],
                subject=claims["sub"],
                roles=claims.get("roles", ()),
                authorized_domains=claims["authorized_domains"],
                clearance=ClearanceLevel(claims["clearance"]),
                principal_type=PrincipalType(
                    claims.get("principal_type", PrincipalType.HUMAN_USER.value)
                ),
                tenant_id=claims.get("tenant_id"),
            )
        except (KeyError, ValueError, ValidationError) as exc:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Token Principal claims failed contract validation",
            ) from exc

        if len(principal.authorized_domains) == 0:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Principal has zero authorized_domains (Fail-Closed)",
            )
        return principal

    def verify_user_bearer_token(
        self,
        authorization: str | None,
        revocation_checker: Callable[[str, str, int], bool] | None = None,
    ) -> Principal:
        return self.verify_user_session(authorization, revocation_checker)[0]

    def verify_user_session(
        self,
        authorization: str | None,
        revocation_checker: Callable[[str, str, int], bool] | None = None,
    ) -> tuple[Principal, str, int, int]:
        """Verify Control Plane user Bearer JWT (`aud=atlas-control-plane`, `user_access`)."""
        raw_token = extract_bearer_token(authorization)
        claims = self._decode_and_verify_signature(raw_token)

        if (
            claims.get("aud") != McpTargetAudience.CONTROL_PLANE.value
            or claims.get("token_use") != TokenUse.USER_ACCESS.value
        ):
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Token audience or token_use is not permitted for Control Plane user API",
            )

        principal = self._parse_principal_from_claims(claims)
        jti, iat, exp = claims["jti"], claims["iat"], claims["exp"]
        if (
            not isinstance(jti, str)
            or not jti
            or type(iat) is not int
            or type(exp) is not int
            or (revocation_checker and revocation_checker(principal.principal_id, jti, iat))
        ):
            raise JwtAuthError(
                status_code=401,
                reason_code=AuthErrorReason.UNAUTHENTICATED,
                detail="Session is invalid",
            )
        return principal, jti, iat, exp

    def verify_internal_mcp_token(
        self,
        authorization: str | None,
        *,
        expected_audience: InternalMcpAudienceLiteral,
    ) -> VerifiedMcpCallContext:
        """Verify internal service-to-MCP Bearer JWT (`AUTH-01` ~ `AUTH-04`)."""
        raw_token = extract_bearer_token(authorization)
        claims = self._decode_and_verify_signature(raw_token)

        if (
            claims.get("aud") != expected_audience.value
            or claims.get("token_use") != TokenUse.INTERNAL_MCP.value
        ):
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail=f"Token audience or token_use rejected; expected internal_mcp for {expected_audience.value}",
            )

        issued_at, expires_at = claims["iat"], claims["exp"]
        if (
            type(issued_at) is not int
            or type(expires_at) is not int
            or not 0 < expires_at - issued_at <= 300
        ):
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Internal MCP token exceeds its permitted lifetime or has invalid timestamps",
            )

        principal = self._parse_principal_from_claims(claims)
        raw_trace_id = claims.get("trace_id")
        raw_session_id = claims.get("mcp_session_id")
        if not isinstance(raw_trace_id, str) or not isinstance(raw_session_id, str):
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Internal MCP token missing required trace_id / mcp_session_id claims",
            )

        expected_session_id = f"mcp_{raw_trace_id}"
        if raw_session_id != expected_session_id:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Internal MCP token mcp_session_id does not match f'mcp_{trace_id}'",
            )

        try:
            return VerifiedMcpCallContext(
                principal=principal,
                audience=expected_audience,
                issuer=str(claims["iss"]),
                jti=str(claims["jti"]),
                trace_id=raw_trace_id,
                mcp_session_id=raw_session_id,
            )
        except ValidationError as exc:
            raise JwtAuthError(
                status_code=403,
                reason_code=AuthErrorReason.AUTHORIZATION_DENIED,
                detail="Internal MCP token session claims failed contract validation",
            ) from exc


def build_require_principal_dependency(
    get_auth_service: Callable[[], JwtAuthService],
    revocation_checker: Callable[[str, str, int], bool] | None = None,
) -> Callable[[str | None], Principal]:
    """Build a FastAPI dependency that enforces Fail-Closed Bearer verification."""

    def _require_principal(
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> Principal:
        service = get_auth_service()
        return service.verify_user_bearer_token(authorization, revocation_checker)

    return _require_principal
