"""Immutable rows for control-plane operations. Each model owns one relational table."""

from typing import ClassVar, Self

from pydantic import Field

from services.control_plane.schemas.contracts import (
    DomainSlug,
    FrozenContractModel,
    NonBlankStr,
    Principal,
)


class VersionedRecord(FrozenContractModel):
    table: ClassVar[str]
    json_fields: ClassVar[tuple[str, ...]] = ()
    record_id: NonBlankStr
    version: int = Field(default=1, ge=1)

    def advance(self, **changes: object) -> Self:
        if "record_id" in changes or "version" in changes:
            raise ValueError("Record identity and revision are managed by the store")
        return self.model_validate(self.model_dump() | changes | {"version": self.version + 1})


class SessionEntry(FrozenContractModel):
    digest: str = Field(pattern="^[0-9a-f]{64}$")
    expires: int = Field(gt=0)
    domains: tuple[DomainSlug, ...] = Field(min_length=1)


class AccountSessions(VersionedRecord):
    table = "account_sessions"
    json_fields = ("entries",)
    min_token_iat: int = Field(default=0, ge=0)
    entries: tuple[SessionEntry, ...] = Field(default=(), max_length=128)


class AccountAuthority(VersionedRecord):
    """Trusted identity provider revision for explicitly delegated work. Never a credential."""

    table = "account_authorities"
    json_fields = ("principal",)
    principal: Principal = Field(repr=False)
    enabled: bool = True
