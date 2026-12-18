"""Bind durable work to a trusted identity revision. No bearer material is persisted."""

from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import Principal
from services.control_plane.schemas.operations import AccountAuthority
from services.control_plane.services.commands import tenant
from services.control_plane.services.errors import AuthorizationDeniedError
from services.control_plane.services.transactions import account_key


def delegate(tx: ControlPlaneUnitOfWork, p: Principal) -> int:
    tenant(p)
    authority = tx.records.shared(AccountAuthority, account_key(p))
    if not authority.enabled or authority.principal != p:
        raise AuthorizationDeniedError
    return authority.version


def resolve(tx: ControlPlaneUnitOfWork, owner: str, org: str, version: int) -> Principal:
    row = tx.records.shared(AccountAuthority, owner)
    if (
        not row.enabled
        or row.version != version
        or tenant(row.principal) != org
        or account_key(row.principal) != owner
    ):
        raise AuthorizationDeniedError
    return row.principal
