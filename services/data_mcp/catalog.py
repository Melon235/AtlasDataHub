"""Authorized discovery and the authoritative snapshot shared with SQL compilation."""

import re
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Any

from services.control_plane.repositories.errors import EntityNotFoundError, IdempotencyConflictError
from services.control_plane.repositories.protocols import ControlPlaneUnitOfWork
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    DataAssetSpec,
    Principal,
    RbacPolicySpec,
)
from services.control_plane.schemas.physical_names import collision_key
from services.control_plane.services.access import effective_policies
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ScopeValidationError,
    read_lineage_catalog,
)
from services.control_plane.services.lineage_service import LineageDirection, LineageGraphService
from services.data_mcp.executor import StaleAuthorizationEpochError
from services.data_mcp.policy_compiler import (
    PolicyCompilationContext,
    asset_policies,
    denied_asset_columns,
    metric_expression_permitted,
)

UowFactory = Callable[[], AbstractContextManager[ControlPlaneUnitOfWork]]


def _physical_bindings(
    uow: ControlPlaneUnitOfWork, active: list[str]
) -> dict[str, tuple[AssetBindingSpec, ...]]:
    names: set[str] = set()
    for binding in uow.asset_bindings.list_by_domains(active):
        if binding.derived_warehouse_table:
            name = collision_key(binding.derived_warehouse_table)
            names.add(name)
            # Short and schema-qualified entries may bind the same physical table.
            if "." not in name:
                names.add(f"derived.{name}")
            elif name.startswith("derived."):
                names.add(name.removeprefix("derived."))
    # A single lookup includes competing owners outside the caller's domains.
    bindings: dict[str, list[AssetBindingSpec]] = {}
    for match in uow.asset_bindings.find_by_derived_tables(sorted(names)):
        if match.derived_warehouse_table:
            bindings.setdefault(match.derived_warehouse_table, []).append(match)
    return {k: tuple(v) for k, v in bindings.items()}


def read_policy_context(
    factory: UowFactory,
    principal: Principal,
    trace_id: str,
    domains: tuple[str, ...],
    max_limit: int = 1000,
    *,
    include_bindings: bool = True,
    target: str | None = None,
) -> PolicyCompilationContext:
    with factory() as uow:
        uow.set_read_only()
        return policy_context_in_transaction(
            uow, principal, trace_id, domains, max_limit, include_bindings, target=target
        )


def policy_context_in_transaction(
    uow: ControlPlaneUnitOfWork,
    principal: Principal,
    trace_id: str,
    domains: tuple[str, ...],
    max_limit: int = 1000,
    include_bindings: bool = True,
    *,
    target: str | None = None,
) -> PolicyCompilationContext:
    epochs = uow.domains.get_domain_epochs(domains)
    active = [d for d in domains if uow.domains.get_by_id(d).is_active]
    if (
        include_bindings
        and len(domains) == len(active) == 1
        and target
        and re.fullmatch(r"derived\.[a-z][a-z0-9_]{0,62}", target)
    ):
        assets_by_id, bindings = _single_relation(uow, principal, active[0], target)
    else:
        assets = uow.data_assets.list_by_scope(active, principal.clearance)
        assets_by_id = {a.asset_id: a for a in assets}
        bindings = _physical_bindings(uow, active) if include_bindings else {}
    policies = effective_policies(uow, principal, active)
    return PolicyCompilationContext(
        principal=principal,
        trace_id=trace_id,
        effective_domains=domains,
        domain_epochs=epochs,
        assets_by_id=assets_by_id,
        bindings_by_derived_table=bindings,
        policies=tuple(policies),
        max_limit=max_limit,
    )


def fixed_table_context(
    uow: ControlPlaneUnitOfWork,
    principal: Principal,
    trace_id: str,
    domain: str,
    table: str,
) -> PolicyCompilationContext:
    """Only for internally constructed, fully qualified, single-table statements.

    Both spellings and all competing owners must reach the compiler, including
    bindings in domains that the requester cannot see. Never reuse a prior grant.
    """
    if domain not in principal.authorized_domains:
        raise AuthorizationDeniedError
    return policy_context_in_transaction(uow, principal, trace_id, (domain,), target=table)


def _single_relation(
    uow: ControlPlaneUnitOfWork, principal: Principal, domain: str, table: str
) -> tuple[dict[str, DataAssetSpec], dict[str, tuple[AssetBindingSpec, ...]]]:
    matches = uow.asset_bindings.find_by_derived_tables((table, table.removeprefix("derived.")))
    grouped: dict[str, list[AssetBindingSpec]] = {}
    for entry in matches:
        if entry.derived_warehouse_table:
            grouped.setdefault(entry.derived_warehouse_table, []).append(entry)
    assets: dict[str, DataAssetSpec] = {}
    if len(matches) == 1 and matches[0].domain_id == domain:
        asset = uow.data_assets.get_by_id(matches[0].asset_id)
        if (
            asset.domain_id == domain
            and asset.is_active
            and principal.clearance.allows(asset.classification)
        ):
            assets[asset.asset_id] = asset
    return assets, {k: tuple(v) for k, v in grouped.items()}


def _domains(principal: Principal, requested: list[str] | None) -> tuple[str, ...]:
    try:
        return principal.resolve_effective_domains(requested)
    except ValueError:
        raise AuthorizationDeniedError() from None


def _project(
    ctx: PolicyCompilationContext, asset: DataAssetSpec, grants: tuple[RbacPolicySpec, ...]
) -> dict[str, Any]:
    denied = denied_asset_columns(ctx.principal, asset, grants)
    # Physical masking expressions may mention a restricted source or another column.
    return {
        "asset_id": asset.asset_id,
        "domain_id": asset.domain_id,
        "asset_name": asset.asset_name,
        "asset_type": asset.asset_type.value,
        "classification": asset.classification.value,
        "schema_columns": [
            c.model_dump(
                mode="json",
                include={"column_name", "data_type", "classification", "masking_strategy"},
            )
            for c in asset.schema_columns
            if c.column_name not in denied
        ],
    }


def list_assets(
    factory: UowFactory,
    principal: Principal,
    trace_id: str,
    requested: list[str] | None,
    query: str | None,
    limit: int,
) -> dict[str, Any]:
    domains = _domains(principal, requested)
    if limit < 0:
        raise ScopeValidationError()
    ctx = read_policy_context(factory, principal, trace_id, domains, include_bindings=False)
    if not ctx.policies:
        raise AuthorizationDeniedError()
    needle = (query or "").casefold()
    assets: list[dict[str, Any]] = []
    for asset in ctx.assets_by_id.values():
        if len(assets) == limit:
            break
        grants = asset_policies(ctx, asset)
        if grants and needle in f"{asset.asset_name} {asset.description}".casefold():
            assets.append(_project(ctx, asset, grants))
    return {"assets": assets}


def describe_asset(
    factory: UowFactory, principal: Principal, trace_id: str, asset_id: str
) -> dict[str, Any]:
    ctx = read_policy_context(factory, principal, trace_id, _domains(principal, None))
    asset = ctx.assets_by_id.get(asset_id)
    if asset is None or not (grants := asset_policies(ctx, asset)):
        raise AuthorizationDeniedError()
    # Include short aliases and competing owners outside the requested scope when
    # determining uniqueness, just as for a compiled physical read.
    physical: dict[str, list[AssetBindingSpec]] = {}
    for key, matches in ctx.bindings_by_derived_table.items():
        table = key if "." in key else f"derived.{key}"
        physical.setdefault(table, []).extend(matches)
    bindings = []
    for table, candidates in sorted(physical.items()):
        if len(candidates) != 1 or not re.fullmatch(
            r"[a-z_][a-z_0-9]{0,62}\.[a-z_][a-z_0-9]{0,62}", table
        ):
            continue
        schema, name = table.split(".")
        binding = candidates[0]
        if (
            schema not in {"raw_restricted", "information_schema"}
            and not schema.startswith("pg_")
            and not name.startswith("pg_")
            and binding.derived_warehouse_table in {table, table.removeprefix("derived.")}
            and binding.asset_id == asset_id
            and binding.domain_id == asset.domain_id
            and binding.masking_pushed_down
        ):
            bindings.append({"derived_warehouse_table": table, "masking_pushed_down": True})
    return {"asset": _project(ctx, asset, grants), "bindings": bindings}


def metric_definition(
    factory: UowFactory, principal: Principal, trace_id: str, domain_id: str, metric_code: str
) -> dict[str, Any]:
    domains = _domains(principal, [domain_id])
    with factory() as uow:
        uow.set_read_only()
        try:
            metric = uow.semantic_metrics.get_by_code(domain_id, metric_code)
        except EntityNotFoundError:
            # A missing epoch remains an infrastructure failure, even on a catalog miss.
            uow.domains.get_domain_epochs(domains)
            raise
        ctx = policy_context_in_transaction(
            uow, principal, trace_id, domains, target=metric.target_derived_table
        )
        if (
            not metric.is_active
            or metric.domain_id != domain_id
            or not principal.clearance.allows(metric.classification)
            or not metric_expression_permitted(metric, ctx)
        ):
            raise AuthorizationDeniedError()
        return {"metric": metric.model_dump(mode="json")}


def get_asset_lineage(
    factory: UowFactory,
    lineage: LineageGraphService,
    principal: Principal,
    trace_id: str,
    asset_id: str,
    direction: str,
    max_depth: int,
    requested_domains: list[str] | None,
) -> dict[str, Any]:
    domains = _domains(principal, requested_domains)
    try:
        traversal = LineageDirection(direction)
    except ValueError:
        raise ScopeValidationError from None
    with read_lineage_catalog(factory, principal, domains, require_policies=True) as (
        snapshot,
        policies,
    ):
        graph = lineage.query_subgraph(
            snapshot,
            principal,
            asset_id,
            trace_id,
            traversal,
            max_depth,
            domains,
            policies=policies,
        )
        return {"lineage": graph.model_dump(mode="json")}


def verify_publications(
    factory: UowFactory, publications: tuple[tuple[str, str, str], ...]
) -> None:
    # A physical generation is releasable only after the matching immutable
    # control-plane commit, including when the publishing process has exited.
    with factory() as uow:
        uow.set_read_only()
        for table, trace, token in publications:
            try:
                record = uow.audit_traces.get_idempotency_record(trace)
            except IdempotencyConflictError:
                raise StaleAuthorizationEpochError() from None
            if (
                record is None
                or record.action != "shadow_table_swap"
                or record.response_entity.get("target_derived_table") != table
                or record.response_entity.get("swap_token") != token
            ):
                raise StaleAuthorizationEpochError()
