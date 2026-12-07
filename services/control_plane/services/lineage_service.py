"""Permission-aware lineage over an in-memory catalog snapshot."""

import hashlib
import hmac
import re
import secrets
from collections import defaultdict
from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Self

import networkx as nx
from pydantic import Field, SerializeAsAny, field_serializer, field_validator, model_validator

from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    AssetType,
    ClearanceLevel,
    DataAssetSpec,
    DomainSpec,
    FrozenContractModel,
    LineageEdge,
    LineageEdgeType,
    LineageNode,
    LineageNodeType,
    LineageSubgraph,
    NonBlankStr,
    Principal,
    RbacPolicySpec,
    SemanticMetricSpec,
)
from services.control_plane.schemas.physical_names import collision_key
from services.control_plane.services.errors import (
    AuthorizationDeniedError,
    ScopeValidationError,
)


class LineageDirection(StrEnum):
    UPSTREAM = "UPSTREAM"
    DOWNSTREAM = "DOWNSTREAM"
    BOTH = "BOTH"


class LineageCycleError(Exception):
    def __init__(self) -> None:
        super().__init__("LINEAGE_CYCLE_DETECTED")


class _SnapshotNode(LineageNode):
    @model_validator(mode="after")
    def _seal_metadata(self) -> Self:
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))
        return self

    @field_serializer("metadata")
    def _serialize_metadata(self, metadata: Mapping[str, str]) -> dict[str, str]:
        return dict(metadata)


class LineageGraphSnapshot(FrozenContractModel):
    domains: tuple[DomainSpec, ...]
    assets: tuple[DataAssetSpec, ...]
    bindings: tuple[AssetBindingSpec, ...]
    metrics: tuple[SemanticMetricSpec, ...]
    extra_nodes: tuple[SerializeAsAny[LineageNode], ...] = ()
    extra_edges: tuple[LineageEdge, ...] = ()

    @field_validator("extra_nodes")
    @classmethod
    def _own_nodes(cls, nodes: tuple[LineageNode, ...]) -> tuple[LineageNode, ...]:
        return tuple(_SnapshotNode.model_validate(n, from_attributes=True) for n in nodes)

    def model_copy(self, *, update: Mapping[str, Any] | None = None, deep: bool = False) -> Self:
        return type(self).model_validate(self.model_dump() | dict(update or {}))

    @field_validator("extra_edges", mode="before")
    @classmethod
    def _reject_self_loops(cls, edges: object) -> object:
        # The base edge contract rejects self-loops during parsing. Preserve the
        # lineage error code before validation could include the offending input.
        if isinstance(edges, (list, tuple)):
            for edge in edges:
                source: object
                target: object
                if isinstance(edge, LineageEdge):
                    source, target = edge.source_node_id, edge.target_node_id
                elif isinstance(edge, dict):
                    source, target = edge.get("source_node_id"), edge.get("target_node_id")
                else:
                    continue
                if source is not None and source == target:
                    raise LineageCycleError()
        return edges


class LineageImpactReport(FrozenContractModel):
    root_asset_id: NonBlankStr
    max_depth: int = Field(strict=True, ge=1, le=16)
    impacted_asset_ids: tuple[NonBlankStr, ...]
    impacted_metric_ids: tuple[NonBlankStr, ...]
    redacted_downstream_count: int = Field(ge=0)
    subgraph: LineageSubgraph


_TYPES = {
    AssetType.WAREHOUSE_TABLE: LineageNodeType.RAW_SOURCE,
    AssetType.DERIVED_TABLE: LineageNodeType.DERIVED_TABLE,
    AssetType.KNOWLEDGE_DOC: LineageNodeType.KNOWLEDGE_DOC,
    AssetType.METRIC_VIEW: LineageNodeType.SEMANTIC_METRIC,
}
_Domains = list[str] | tuple[str, ...] | None


def _table(name: str) -> str:
    name = collision_key(name)
    return name if "." in name else f"derived.{name}"


def _physical_reference(name: str) -> str | None:
    # Collision keys are conservative vetoes. Only PostgreSQL-identical names
    # may establish an edge: quoting preserves case and internal whitespace.
    parts = [part.strip() for part in name.split(".")]
    identifier = r'(?:[A-Za-z_][A-Za-z_0-9]{0,62}|"[a-z_][a-z_0-9]{0,62}")'
    if len(parts) not in (1, 2) or not all(re.fullmatch(identifier, part) for part in parts):
        return None
    return _table(name)


def _controlled_table(name: str) -> bool:
    if not re.fullmatch(r"[a-z_][a-z_0-9]{0,62}\.[a-z_][a-z_0-9]{0,62}", name):
        return False
    schema, table = name.split(".")
    return schema not in {"raw_restricted", "information_schema"} and not (
        schema.startswith("pg_") or table.startswith("pg_")
    )


def _invalid() -> ScopeValidationError:
    return ScopeValidationError("INVALID_LINEAGE_SNAPSHOT")


class _Topology:
    """Retain all typed relationships while the simple DAG supplies reachability."""

    def __init__(self) -> None:
        self.dag = nx.DiGraph()
        self.nodes: dict[str, LineageNode] = {}
        self.edges: dict[tuple[str, str, LineageEdgeType], LineageEdge] = {}

    def add_node(self, node: LineageNode) -> None:
        if node.node_id in self.nodes:
            raise _invalid()
        self.nodes[node.node_id] = node
        self.dag.add_node(node.node_id)

    def link(
        self, source: str, target: str, kind: LineageEdgeType, summary: str | None = None
    ) -> None:
        if source == target:
            raise LineageCycleError()
        if source not in self.nodes or target not in self.nodes:
            raise _invalid()
        key = (source, target, kind)
        prior = self.edges.get(key)
        if prior and prior.transformation_summary is not None:
            if summary is not None and summary != prior.transformation_summary:
                raise _invalid()
            return
        self.edges[key] = LineageEdge(
            source_node_id=source,
            target_node_id=target,
            edge_type=kind,
            transformation_summary=summary,
        )
        self.dag.add_edge(source, target)


def _build(
    snapshot: LineageGraphSnapshot,
    assets: dict[str, DataAssetSpec],
    visible: set[str],
    domains: set[str],
    clearance: ClearanceLevel,
    policy_caps: dict[str, ClearanceLevel] | None,
) -> _Topology:
    """Derive the full DAG and extend asset grants to its authorized dependent nodes."""
    graph = _Topology()
    owners: dict[str, list[str]] = defaultdict(list)
    resolved_names: set[str] = set()
    table_names: dict[str, set[str]] = defaultdict(set)
    for binding in snapshot.bindings:
        asset = assets.get(binding.asset_id)
        if asset is None or asset.domain_id != binding.domain_id:
            raise _invalid()
        if binding.derived_warehouse_table:
            key = _table(binding.derived_warehouse_table)
            owners[key].append(asset.asset_id)
            if _physical_reference(binding.derived_warehouse_table) == key:
                resolved_names.add(key)
            if (
                binding.masking_pushed_down
                and _controlled_table(key)
                and binding.derived_warehouse_table in {key, key.removeprefix("derived.")}
            ):
                table_names[asset.asset_id].add(key)

    for asset in assets.values():
        names = [n for n in table_names[asset.asset_id] if len(owners[n]) == 1]
        kind = _TYPES[asset.asset_type]
        graph.add_node(
            LineageNode(
                node_id=asset.asset_id,
                node_type=kind,
                domain_id=asset.domain_id,
                display_name=asset.asset_name,
                classification=ClearanceLevel.RESTRICTED
                if kind == LineageNodeType.RAW_SOURCE
                else asset.classification,
                qualified_name=names[0] if len(names) == 1 else None,
            )
        )

    # Synthetic sources and documents belong to the domain of their consuming
    # record. Multiple references in that domain share one node.
    references: dict[tuple[LineageNodeType, str, str], str] = {}
    reference_caps: dict[str, ClearanceLevel] = {}
    shared_references: dict[tuple[LineageNodeType, str], set[str]] = defaultdict(set)

    def reference(
        kind: LineageNodeType,
        name: str,
        consumer: LineageNode,
        edge: LineageEdgeType,
        *,
        identifiable: bool = True,
    ) -> None:
        raw = kind == LineageNodeType.RAW_SOURCE
        key = (kind, consumer.domain_id, name)
        if key not in references:
            prefix = "raw" if raw else "doc"
            node_id = f"{prefix}:{consumer.domain_id}:{name}"
            graph.add_node(
                LineageNode(
                    node_id=node_id,
                    node_type=kind,
                    domain_id=consumer.domain_id,
                    display_name=name,
                    qualified_name=name,
                    classification=ClearanceLevel.RESTRICTED if raw else consumer.classification,
                )
            )
            references[key] = node_id
        node_id = references[key]
        shared_references[(kind, collision_key(name) if raw else name)].add(node_id)
        node = graph.nodes[node_id]
        # Shared documents take the highest classification of their consumers.
        if consumer.classification.rank > node.classification.rank:
            graph.nodes[node_id] = node.model_copy(
                update={"classification": consumer.classification}
            )
        if identifiable and consumer.node_id in visible:
            owner_cap = policy_caps[consumer.node_id] if policy_caps is not None else clearance
            previous = reference_caps.get(node_id)
            if previous is None or owner_cap.rank > previous.rank:
                reference_caps[node_id] = owner_cap
        graph.link(node_id, consumer.node_id, edge)

    def document(name: str, consumer: LineageNode) -> None:
        registered = assets.get(name)
        if registered and registered.asset_type == AssetType.KNOWLEDGE_DOC:
            graph.link(name, consumer.node_id, LineageEdgeType.GOVERNED_BY_DOC)
        else:
            reference(
                LineageNodeType.KNOWLEDGE_DOC, name, consumer, LineageEdgeType.GOVERNED_BY_DOC
            )

    for binding in snapshot.bindings:
        consumer = graph.nodes[binding.asset_id]
        if binding.raw_source_ref:
            key = _table(binding.raw_source_ref)
            upstream = owners.get(key, [])
            resolved = (
                len(upstream) == 1
                and _physical_reference(binding.raw_source_ref) == key
                and key in table_names[upstream[0]]
            )
            raw_owner = (
                key.startswith("raw_restricted.")
                and len(upstream) == 1
                and assets[upstream[0]].asset_type == AssetType.WAREHOUSE_TABLE
                and assets[upstream[0]].domain_id == binding.domain_id
                and binding.raw_source_ref == key
                and key in resolved_names
            )
            if (resolved or raw_owner) and upstream[0] != consumer.node_id:
                graph.link(
                    upstream[0],
                    consumer.node_id,
                    LineageEdgeType.MASKED_INTO
                    if raw_owner and binding.masking_pushed_down
                    else LineageEdgeType.DERIVED_FROM,
                )
            else:
                reference(
                    LineageNodeType.RAW_SOURCE,
                    binding.raw_source_ref,
                    consumer,
                    LineageEdgeType.MASKED_INTO
                    if binding.masking_pushed_down
                    else LineageEdgeType.DERIVED_FROM,
                    identifiable=not upstream or resolved and upstream[0] in visible,
                )
        if binding.knowledge_document_id:
            document(binding.knowledge_document_id, consumer)

    for metric in snapshot.metrics:
        node = LineageNode(
            node_id=f"metric:{metric.metric_id}",
            node_type=LineageNodeType.SEMANTIC_METRIC,
            domain_id=metric.domain_id,
            display_name=metric.display_name,
            classification=metric.classification,
        )
        graph.add_node(node)
        target_key = _physical_reference(metric.target_derived_table)
        targets = (
            owners[target_key] if target_key in resolved_names and target_key is not None else ()
        )
        if len(targets) == 1:
            target = targets[0]
            graph.link(target, node.node_id, LineageEdgeType.COMPUTES_METRIC)
            if (
                metric.is_active
                and (policy_caps is None or assets[target].domain_id == metric.domain_id)
                and target_key in table_names[target]
                and target in visible
                and node.domain_id in domains
                and clearance.allows(metric.classification)
                and (policy_caps is None or policy_caps[target].allows(metric.classification))
            ):
                visible.add(node.node_id)
                if policy_caps is not None:
                    policy_caps[node.node_id] = policy_caps[target]
        document(metric.governing_document_id, node)

    for copies in shared_references.values():
        # Synthetic IDs are domain-local. A reference shared across domains
        # retains the highest classification and requires grants in every owner scope.
        highest = max((graph.nodes[key].classification for key in copies), key=lambda c: c.rank)
        if all(key in reference_caps and reference_caps[key].allows(highest) for key in copies):
            for key in copies:
                graph.nodes[key] = graph.nodes[key].model_copy(update={"classification": highest})
            visible.update(copies)

    for extra in snapshot.extra_nodes:
        if extra.node_type == LineageNodeType.RAW_SOURCE:
            extra = extra.model_copy(update={"classification": ClearanceLevel.RESTRICTED})
        graph.add_node(extra)
        if (
            not extra.is_redacted
            and extra.node_type != LineageNodeType.SEMANTIC_METRIC
            and policy_caps is None
        ):
            visible.add(extra.node_id)
    for edge in snapshot.extra_edges:
        graph.link(
            edge.source_node_id, edge.target_node_id, edge.edge_type, edge.transformation_summary
        )
    if not nx.is_directed_acyclic_graph(graph.dag):
        raise LineageCycleError()
    return graph


class LineageGraphService:
    def __init__(self, *, redaction_secret: bytes | None = None) -> None:
        if redaction_secret is None:
            redaction_secret = secrets.token_bytes(32)
        if (
            not isinstance(redaction_secret, bytes)
            or len(redaction_secret) < 16
            or not any(redaction_secret)
        ):
            raise ValueError("INVALID_REDACTION_SECRET")
        self._secret = redaction_secret

    def _redact(self, node: LineageNode, trace_id: str) -> LineageNode:
        digest = hmac.new(self._secret, f"{trace_id}\0{node.node_id}".encode(), hashlib.sha256)
        return LineageNode(
            node_id=f"redacted_{digest.hexdigest()[:16]}",
            node_type=node.node_type,
            domain_id="redacted",
            display_name=f"Redacted {node.node_type.value}",
            classification=ClearanceLevel.RESTRICTED,
            is_redacted=True,
        )

    def query_subgraph(
        self,
        snapshot: LineageGraphSnapshot,
        principal: Principal,
        root_asset_id: str,
        trace_id: str,
        direction: LineageDirection = LineageDirection.BOTH,
        max_depth: int = 3,
        requested_domains: _Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
        policies: tuple[RbacPolicySpec, ...] | None = None,
    ) -> LineageSubgraph:
        if (
            type(max_depth) is not int
            or not 1 <= max_depth <= 16
            or not isinstance(trace_id, str)
            or not trace_id.strip()
            or "\0" in trace_id
        ):
            raise ScopeValidationError("INVALID_SCOPE")
        try:
            trace_id.encode()
            direction = LineageDirection(direction)
        except ValueError:
            raise ScopeValidationError("INVALID_SCOPE") from None
        try:
            if requested_domains is not None and not isinstance(requested_domains, (tuple, list)):
                raise ValueError
            effective = set(principal.resolve_effective_domains(requested_domains))
            clearance = principal.clearance.cap_at(requested_max_clearance)
        except (TypeError, ValueError, AttributeError):
            raise AuthorizationDeniedError("AUTHORIZATION_DENIED") from None

        domains = {d.domain_id: d for d in snapshot.domains}
        assets = {a.asset_id: a for a in snapshot.assets}
        if len(domains) != len(snapshot.domains) or len(assets) != len(snapshot.assets):
            raise _invalid()
        if not effective <= domains.keys():
            raise AuthorizationDeniedError("AUTHORIZATION_DENIED")
        active = {d for d in effective if domains[d].is_active}
        caps: dict[str, ClearanceLevel] | None = None
        if policies is not None:
            caps = {}
            matches = {
                principal.principal_id,
                *principal.roles,
                *(f"role:{r}" for r in principal.roles),
            }
            for p in policies:
                if not p.is_active or p.domain_id not in active or p.principal_match not in matches:
                    continue
                for key in p.allowed_assets:
                    asset = assets.get(key)
                    if (
                        asset
                        and asset.domain_id == p.domain_id
                        and p.max_clearance.allows(asset.classification)
                    ):
                        caps[key] = p.max_clearance.cap_at(caps.get(key))
        visible = {
            a.asset_id
            for a in assets.values()
            if a.domain_id in active
            and a.is_active
            and clearance.allows(a.classification)
            and (caps is None or a.asset_id in caps)
            and (
                a.asset_type != AssetType.WAREHOUSE_TABLE
                or clearance == ClearanceLevel.RESTRICTED
                and (caps is None or caps[a.asset_id] == ClearanceLevel.RESTRICTED)
            )
        }
        if root_asset_id not in visible:
            raise AuthorizationDeniedError("AUTHORIZATION_DENIED")
        graph = _build(snapshot, assets, visible, active, clearance, caps)
        reached = {root_asset_id}
        if direction != LineageDirection.UPSTREAM:
            reached.update(
                nx.single_source_shortest_path_length(graph.dag, root_asset_id, cutoff=max_depth)
            )
        if direction != LineageDirection.DOWNSTREAM:
            reached.update(
                nx.single_source_shortest_path_length(
                    graph.dag.reverse(copy=False), root_asset_id, cutoff=max_depth
                )
            )
        # Free-text summaries have no field-level classification of their own.
        full_detail = (
            policies is None
            and clearance == ClearanceLevel.RESTRICTED
            and active == domains.keys()
            and len(visible) == len(graph.nodes)
        )
        projection = {}
        for key in reached:
            node = graph.nodes[key]
            if (
                key not in visible
                or node.domain_id not in active
                or not clearance.allows(node.classification)
                or node.node_type == LineageNodeType.RAW_SOURCE
                and clearance != ClearanceLevel.RESTRICTED
            ):
                node = self._redact(node, trace_id)
            projection[key] = node
        if len({n.node_id for n in projection.values()}) != len(projection):
            raise _invalid()
        edges = []
        for (source, target, kind), original in graph.edges.items():
            if source in reached and target in reached:
                left, right = projection[source], projection[target]
                edges.append(
                    LineageEdge(
                        source_node_id=left.node_id,
                        target_node_id=right.node_id,
                        edge_type=kind,
                        transformation_summary=None
                        if left.is_redacted or right.is_redacted or not full_detail
                        else original.transformation_summary,
                    )
                )
        return LineageSubgraph(
            root_asset_id=root_asset_id,
            nodes=tuple(sorted(projection.values(), key=lambda n: n.node_id)),
            edges=tuple(
                sorted(edges, key=lambda e: (e.source_node_id, e.target_node_id, e.edge_type.value))
            ),
            redacted_node_count=sum(n.is_redacted for n in projection.values()),
        )

    def analyze_impact(
        self,
        snapshot: LineageGraphSnapshot,
        principal: Principal,
        root_asset_id: str,
        trace_id: str,
        max_depth: int = 3,
        requested_domains: _Domains = None,
        requested_max_clearance: ClearanceLevel | None = None,
        policies: tuple[RbacPolicySpec, ...] | None = None,
    ) -> LineageImpactReport:
        subgraph = self.query_subgraph(
            snapshot,
            principal,
            root_asset_id,
            trace_id,
            LineageDirection.DOWNSTREAM,
            max_depth,
            requested_domains,
            requested_max_clearance,
            policies,
        )
        visible = {
            n.node_id for n in subgraph.nodes if not n.is_redacted and n.node_id != root_asset_id
        }
        return LineageImpactReport(
            root_asset_id=root_asset_id,
            max_depth=max_depth,
            subgraph=subgraph,
            impacted_asset_ids=tuple(
                sorted(a.asset_id for a in snapshot.assets if a.asset_id in visible)
            ),
            impacted_metric_ids=tuple(
                sorted(m.metric_id for m in snapshot.metrics if f"metric:{m.metric_id}" in visible)
            ),
            redacted_downstream_count=subgraph.redacted_node_count,
        )
