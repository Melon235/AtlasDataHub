"""Offline lineage contracts, including the complete serialized security boundary."""

import hashlib
import hmac
from pathlib import Path

import pytest
from pydantic import ValidationError

from scripts.check_import_boundaries import check_repository
from services.control_plane.schemas.contracts import (
    AssetBindingSpec,
    ClearanceLevel,
    LineageEdge,
    LineageEdgeType,
    LineageNode,
    LineageNodeType,
    Principal,
    RbacPolicySpec,
)
from services.control_plane.services.governance_service import (
    AuthorizationDeniedError,
    ScopeValidationError,
)
from services.control_plane.services.lineage_service import (
    LineageCycleError,
    LineageDirection,
    LineageGraphService,
    LineageGraphSnapshot,
)
from tests.unit.test_repositories_uow import asset, domain, metric

RESTRICTED = ClearanceLevel.RESTRICTED
INTERNAL = ClearanceLevel.INTERNAL
SECRET = bytes(range(32))
SVC = LineageGraphService(redaction_secret=SECRET)
HR = "hr_emp"
SALES = "sales_comp"
RAW = "raw_restricted.hr_payroll"
METRIC = "rev_per_head"
TRACE = "trace_lineage"


def user(*domains: str, level: ClearanceLevel = INTERNAL) -> Principal:
    return Principal(
        principal_id="alice",
        subject="alice",
        roles=("analyst",),
        authorized_domains=domains,
        clearance=level,
    )


def bind(key: str, scope: str, table: str, origin: str | None = None) -> AssetBindingSpec:
    return AssetBindingSpec(
        binding_id=key,
        asset_id=key,
        domain_id=scope,
        derived_warehouse_table=table,
        raw_source_ref=origin,
    )


def edge(
    source: str,
    target: str,
    summary: str | None = None,
    kind: LineageEdgeType = LineageEdgeType.DERIVED_FROM,
) -> LineageEdge:
    return LineageEdge(
        source_node_id=source, target_node_id=target, edge_type=kind, transformation_summary=summary
    )


def catalog() -> LineageGraphSnapshot:
    return LineageGraphSnapshot(
        domains=(domain("sales"), domain("hr")),
        assets=(asset(HR, "hr"), asset(SALES)),
        bindings=(
            bind(HR, "hr", "derived.hr_emp_masked", RAW),
            bind(SALES, "sales", "derived.sales_comp", "HR_EMP_MASKED").model_copy(
                update={"knowledge_document_id": "handbook"}
            ),
        ),
        metrics=(
            metric().model_copy(
                update={
                    "metric_id": METRIC,
                    "target_derived_table": "Sales_Comp",
                    "governing_document_id": "handbook",
                }
            ),
        ),
        extra_edges=(edge(HR, SALES, "private payroll column"),),
    )


def grant(
    *allowed: str,
    scope: str = "sales",
    subject: str = "role:analyst",
    cap: ClearanceLevel = INTERNAL,
) -> RbacPolicySpec:
    return RbacPolicySpec(
        policy_id="p",
        principal_match=subject,
        domain_id=scope,
        max_clearance=cap,
        allowed_assets=allowed,
    )


def opaque(trace: str, key: str) -> str:
    return "redacted_" + hmac.digest(SECRET, f"{trace}\0{key}".encode(), "sha256").hex()[:16]


def test_full_topology_and_order_are_deterministic() -> None:
    snapshot = catalog()
    high = user("sales", "hr", level=RESTRICTED)
    graph = SVC.query_subgraph(snapshot, high, SALES, TRACE)
    edges = [(e.source_node_id, e.target_node_id, e.edge_type.value) for e in graph.edges]
    assert edges == sorted(
        [
            (f"raw:hr:{RAW}", HR, "MASKED_INTO"),
            (HR, SALES, "DERIVED_FROM"),
            ("doc:sales:handbook", SALES, "GOVERNED_BY_DOC"),
            (SALES, f"metric:{METRIC}", "COMPUTES_METRIC"),
            ("doc:sales:handbook", f"metric:{METRIC}", "GOVERNED_BY_DOC"),
        ]
    )
    assert graph.redacted_node_count == 0
    assert [n.node_id for n in graph.nodes] == sorted({i for s, t, _ in edges for i in (s, t)})
    raw = next(n for n in graph.nodes if n.node_type == LineageNodeType.RAW_SOURCE)
    assert (raw.classification, raw.qualified_name) == (RESTRICTED, RAW)
    assert any(e.transformation_summary == "private payroll column" for e in graph.edges)
    shuffled = snapshot.model_copy(
        update={"assets": snapshot.assets[::-1], "bindings": snapshot.bindings[::-1]}
    )
    assert (
        SVC.query_subgraph(shuffled, high, SALES, TRACE).model_dump_json()
        == graph.model_dump_json()
    )


def test_cross_domain_json_and_induced_edges_do_not_disclose_hidden_details() -> None:
    g = SVC.query_subgraph(catalog(), user("sales"), SALES, TRACE)
    hidden = {n.node_id for n in g.nodes if n.is_redacted}
    assert (
        hidden == {opaque(TRACE, HR), opaque(TRACE, f"raw:hr:{RAW}")} and g.redacted_node_count == 2
    )
    for n in g.nodes:
        if n.is_redacted:
            assert (
                n.domain_id,
                n.qualified_name,
                n.metadata,
                n.classification,
                n.display_name,
            ) == ("redacted", None, {}, RESTRICTED, f"Redacted {n.node_type.value}")
    assert {
        (e.source_node_id, e.target_node_id) for e in g.edges if e.source_node_id in hidden
    } == {(opaque(TRACE, HR), SALES), (opaque(TRACE, f"raw:hr:{RAW}"), opaque(TRACE, HR))}
    assert all(
        e.transformation_summary is None
        for e in g.edges
        if {e.source_node_id, e.target_node_id} & hidden
    )
    assert all(
        s not in g.model_dump_json()
        for s in ("hr", "hr_payroll", "hr_emp", "raw_restricted", "private payroll column")
    )


def test_hmac_trace_key_and_default_instance_isolation() -> None:
    def ids(service: LineageGraphService, trace: str) -> set[str]:
        return {
            n.node_id
            for n in service.query_subgraph(catalog(), user("sales"), SALES, trace).nodes
            if n.is_redacted
        }

    current = ids(SVC, TRACE)
    assert opaque(TRACE, HR) in current and current == ids(
        LineageGraphService(redaction_secret=SECRET), TRACE
    )
    assert current.isdisjoint(ids(SVC, "trace_other"))
    assert "redacted_" + hashlib.sha256(f"{TRACE}:{HR}".encode()).hexdigest()[:16] not in current
    random_instance = LineageGraphService()
    assert ids(random_instance, TRACE) == ids(random_instance, TRACE)
    assert ids(random_instance, TRACE).isdisjoint(ids(LineageGraphService(), TRACE))


@pytest.mark.parametrize("secret", [b"", b"x" * 15, bytes(16), bytes(32)])
def test_reject_weak_secrets(secret: bytes) -> None:
    with pytest.raises(ValueError, match="^INVALID_REDACTION_SECRET$"):
        LineageGraphService(redaction_secret=secret)


@pytest.mark.parametrize("requested", [[], ["outside"], ["hr"]])
def test_domain_scope_fail_closed(requested: list[str]) -> None:
    with pytest.raises(AuthorizationDeniedError, match="^AUTHORIZATION_DENIED$"):
        SVC.query_subgraph(catalog(), user("sales"), SALES, TRACE, requested_domains=requested)
    with pytest.raises(AuthorizationDeniedError):
        SVC.query_subgraph(catalog(), user("sales", "missing"), SALES, TRACE)


@pytest.mark.parametrize("bad", [0, -1, 17, True])
def test_invalid_depth(bad: int) -> None:
    with pytest.raises(ScopeValidationError):
        SVC.analyze_impact(catalog(), user("sales"), SALES, TRACE, bad)


@pytest.mark.parametrize("trace", ["", "  ", "x\0y"])
def test_invalid_trace(trace: str) -> None:
    with pytest.raises(ScopeValidationError):
        SVC.query_subgraph(catalog(), user("sales"), SALES, trace)


def test_direction_bfs_is_not_an_undirected_walk() -> None:
    s = catalog()
    other = asset("sibling")
    s = s.model_copy(
        update={"assets": (*s.assets, other), "extra_edges": (*s.extra_edges, edge(HR, "sibling"))}
    )
    p = user("sales", "hr", level=RESTRICTED)

    def ids(direction: LineageDirection, depth: int) -> set[str]:
        return {n.node_id for n in SVC.query_subgraph(s, p, SALES, TRACE, direction, depth).nodes}

    assert ids(LineageDirection.UPSTREAM, 1) == {SALES, HR, "doc:sales:handbook"}
    assert ids(LineageDirection.DOWNSTREAM, 16) == {SALES, f"metric:{METRIC}"}
    both = ids(LineageDirection.BOTH, 2)
    assert both == ids(LineageDirection.UPSTREAM, 2) | ids(LineageDirection.DOWNSTREAM, 2)
    assert "sibling" not in both and f"raw:hr:{RAW}" in both


@pytest.mark.parametrize("size", [2, 3])
def test_binding_cycles_hide_names(size: int) -> None:
    keys = [f"private_{i}" for i in range(size)]
    s = LineageGraphSnapshot(
        domains=(domain(),),
        assets=tuple(asset(k) for k in keys),
        metrics=(),
        bindings=tuple(bind(k, "sales", k, keys[i - 1]) for i, k in enumerate(keys)),
    )
    with pytest.raises(LineageCycleError, match="^LINEAGE_CYCLE_DETECTED$"):
        SVC.query_subgraph(s, user("sales"), keys[0], TRACE)


def test_whole_graph_cycle_and_self_loop() -> None:
    s = catalog()
    disconnected = tuple(asset(k, "hr") for k in ("one", "two", "three"))
    s = s.model_copy(
        update={
            "assets": (*s.assets, *disconnected),
            "extra_edges": (edge("one", "two"), edge("two", "three"), edge("three", "one")),
        }
    )
    with pytest.raises(LineageCycleError, match="^LINEAGE_CYCLE_DETECTED$"):
        SVC.query_subgraph(s, user("sales"), SALES, TRACE, max_depth=1)
    with pytest.raises(LineageCycleError, match="^LINEAGE_CYCLE_DETECTED$"):
        catalog().model_copy(
            update={
                "extra_edges": [
                    {"source_node_id": HR, "target_node_id": HR, "edge_type": "DERIVED_FROM"}
                ]
            }
        )


@pytest.mark.parametrize(
    "reason",
    [
        "absent",
        "wrong_domain",
        "inactive_domain",
        "inactive_asset",
        "clearance",
        "no_policy",
        "wrong_subject",
        "inactive_policy",
    ],
)
def test_root_denials_are_identical(reason: str) -> None:
    s = catalog()
    root = SALES
    policies: tuple[RbacPolicySpec, ...] | None = None
    if reason == "absent":
        root = "missing"
    elif reason == "wrong_domain":
        root = HR
    elif reason == "inactive_domain":
        s = s.model_copy(update={"domains": (domain("sales", active=False), domain("hr"))})
    elif reason in {"clearance", "inactive_asset"}:
        s = s.model_copy(
            update={
                "assets": (
                    s.assets[0],
                    asset(
                        SALES,
                        level=RESTRICTED if reason == "clearance" else INTERNAL,
                        active=reason != "inactive_asset",
                    ),
                )
            }
        )
    else:
        policies = {
            "no_policy": (),
            "wrong_subject": (grant(SALES, subject="other"),),
            "inactive_policy": (grant(SALES).model_copy(update={"is_active": False}),),
        }[reason]
    with pytest.raises(AuthorizationDeniedError, match="^AUTHORIZATION_DENIED$"):
        SVC.query_subgraph(s, user("sales"), root, TRACE, policies=policies)


def test_impact_counts_only_visible_registered_entities() -> None:
    s = catalog()
    new = (asset("allowed"), asset("blocked"), asset("secret", level=RESTRICTED))
    s = s.model_copy(
        update={
            "assets": (*s.assets, *new),
            "extra_edges": (
                edge(SALES, "allowed"),
                edge("allowed", "blocked", "hidden formula"),
                edge("blocked", "secret"),
            ),
        }
    )
    report = SVC.analyze_impact(
        s,
        user("sales", level=RESTRICTED),
        SALES,
        TRACE,
        requested_max_clearance=INTERNAL,
        policies=(grant(SALES, "allowed", "secret"),),
    )
    assert report.impacted_asset_ids == ("allowed",) and report.impacted_metric_ids == (METRIC,)
    assert report.redacted_downstream_count == report.subgraph.redacted_node_count == 2
    assert all(w not in report.model_dump_json() for w in ("blocked", "secret", "hidden formula"))
    unrestricted = SVC.analyze_impact(s, user("sales", level=RESTRICTED), SALES, TRACE)
    assert unrestricted.impacted_asset_ids == ("allowed", "blocked", "secret")


@pytest.mark.parametrize("change", ["ambiguous", "inactive", "policy_cap", "unreadable_target"])
def test_metric_requires_readable_unambiguous_target(change: str) -> None:
    s = catalog()
    extra_edges = (*s.extra_edges, edge(HR, f"metric:{METRIC}"))
    updates: dict[str, object] = {"extra_edges": extra_edges}
    policies: tuple[RbacPolicySpec, ...] = (grant(HR, scope="hr"), grant(SALES))
    if change == "ambiguous":
        updates["bindings"] = (
            *s.bindings,
            bind(HR, "hr", "SALES_COMP").model_copy(update={"binding_id": "alternate"}),
        )
    elif change == "inactive":
        updates["metrics"] = (s.metrics[0].model_copy(update={"is_active": False}),)
    elif change == "policy_cap":
        updates["metrics"] = (s.metrics[0].model_copy(update={"classification": RESTRICTED}),)
    else:
        policies = policies[:1]
    report = SVC.analyze_impact(
        s.model_copy(update=updates),
        user("hr", "sales", level=RESTRICTED),
        HR,
        TRACE,
        policies=policies,
    )
    assert not report.impacted_metric_ids and METRIC not in report.model_dump_json()


def test_snapshot_ownership_extra_edges_and_validation() -> None:
    s = catalog()
    job = LineageNode(
        node_id="job",
        node_type=LineageNodeType.PIPELINE_JOB,
        domain_id="sales",
        display_name="job",
        metadata={"version": "1"},
    )
    s = s.model_copy(update={"extra_nodes": (job,), "extra_edges": (edge(SALES, "job"),)})
    job.metadata["version"] = "2"
    with pytest.raises(TypeError):
        s.extra_nodes[0].metadata["version"] = "3"
    with pytest.raises(ValidationError):
        s.extra_nodes = ()
    assert LineageNode.model_validate_json(s.extra_nodes[0].model_dump_json()).metadata == {
        "version": "1"
    }
    assert LineageGraphSnapshot.model_validate_json(s.model_dump_json()) == s
    assert SVC.analyze_impact(s, user("sales"), SALES, TRACE).subgraph.nodes
    for invalid in (
        s.model_copy(update={"extra_nodes": (job, job)}),
        s.model_copy(update={"extra_edges": (edge(SALES, "missing"),)}),
    ):
        with pytest.raises(ScopeValidationError, match="^INVALID_LINEAGE_SNAPSHOT$"):
            SVC.query_subgraph(invalid, user("sales"), SALES, TRACE)


@pytest.mark.parametrize(
    "module",
    [
        "psycopg",
        "httpx",
        "redis",
        "mcp",
        "pathlib",
        "networkx.readwrite",
        "services.control_plane.main",
    ],
)
def test_lineage_import_boundary(tmp_path: Path, module: str) -> None:
    path = tmp_path / "services/control_plane/services/lineage_service.py"
    path.parent.mkdir(parents=True)
    path.write_text(f"import networkx\nimport hmac\nimport {module}\n", encoding="utf8")
    violations = check_repository(tmp_path)
    assert violations and all(v.line == 3 for v in violations)


@pytest.mark.parametrize("ceiling", [INTERNAL, ClearanceLevel.CONFIDENTIAL])
def test_raw_source_stays_hidden_inside_authorized_domain(ceiling: ClearanceLevel) -> None:
    s = catalog()
    caller = user("hr", level=RESTRICTED)
    for graph in (
        SVC.query_subgraph(
            s, caller, HR, TRACE, LineageDirection.UPSTREAM, requested_max_clearance=ceiling
        ),
        SVC.query_subgraph(
            s,
            caller,
            HR,
            TRACE,
            LineageDirection.UPSTREAM,
            policies=(grant(HR, scope="hr", cap=ceiling),),
        ),
    ):
        assert graph.redacted_node_count == 1
        assert RAW not in graph.model_dump_json()
        assert any(n.node_type == LineageNodeType.RAW_SOURCE and n.is_redacted for n in graph.nodes)


@pytest.mark.parametrize("subject", ["alice", "analyst", "role:analyst"])
def test_upstream_same_domain_policy_redacts_intermediate_only(subject: str) -> None:
    s = LineageGraphSnapshot(
        domains=(domain(),),
        metrics=(),
        bindings=(),
        assets=(asset("first"), asset("middle"), asset("last")),
        extra_edges=(edge("first", "middle", "private transformation"), edge("middle", "last")),
    )
    graph = SVC.query_subgraph(
        s,
        user("sales"),
        "last",
        TRACE,
        LineageDirection.UPSTREAM,
        policies=(grant("first", "last", subject=subject),),
    )
    assert {n.node_id for n in graph.nodes if not n.is_redacted} == {"first", "last"}
    assert graph.redacted_node_count == 1
    assert {(e.source_node_id, e.target_node_id) for e in graph.edges} == {
        ("first", opaque(TRACE, "middle")),
        (opaque(TRACE, "middle"), "last"),
    }
    assert (
        "middle" not in graph.model_dump_json()
        and "private transformation" not in graph.model_dump_json()
    )


def test_cross_scope_references_do_not_reveal_shared_restricted_document() -> None:
    high_metric = metric().model_copy(
        update={
            "classification": RESTRICTED,
            "target_derived_table": "sales_comp",
            "governing_document_id": "handbook",
        }
    )
    s = catalog().model_copy(update={"metrics": (high_metric,)})
    graph = SVC.query_subgraph(
        s, user("sales", level=RESTRICTED), SALES, TRACE, policies=(grant(SALES),)
    )
    assert "handbook" not in graph.model_dump_json()


def test_ambiguous_physical_name_cannot_pick_an_upstream_owner() -> None:
    s = catalog()
    second = asset("second", "sales")
    s = s.model_copy(
        update={
            "assets": (*s.assets, second),
            "bindings": (*s.bindings, bind("second", "sales", '"derived"."HR_EMP_MASKED"')),
            "extra_edges": (),
        }
    )
    g = SVC.query_subgraph(
        s, user("sales", "hr", level=RESTRICTED), SALES, TRACE, LineageDirection.UPSTREAM
    )
    assert {n.node_type for n in g.nodes if n.is_redacted} == {LineageNodeType.RAW_SOURCE}
    assert all(n.node_id not in {HR, "second"} for n in g.nodes)
    assert "hr_emp_masked" not in g.model_dump_json().lower()


def test_induced_graph_keeps_multiple_edge_types_between_visible_endpoints() -> None:
    s = catalog()
    s = s.model_copy(
        update={
            "extra_edges": (
                *s.extra_edges,
                edge(HR, SALES, "job reference", LineageEdgeType.CONSUMED_BY),
            )
        }
    )
    g = SVC.query_subgraph(s, user("sales", "hr", level=RESTRICTED), SALES, TRACE)
    assert {
        (e.edge_type, e.transformation_summary)
        for e in g.edges
        if e.source_node_id == HR and e.target_node_id == SALES
    } == {
        (LineageEdgeType.DERIVED_FROM, "private payroll column"),
        (LineageEdgeType.CONSUMED_BY, "job reference"),
    }


def test_requested_clearance_cannot_elevate_raw_or_reactivate_a_domain() -> None:
    s = catalog().model_copy(update={"domains": (domain("sales"), domain("hr", active=False))})
    g = SVC.query_subgraph(s, user("sales", "hr"), SALES, TRACE, requested_max_clearance=RESTRICTED)
    assert opaque(TRACE, HR) in {n.node_id for n in g.nodes if n.is_redacted}
    assert all(term not in g.model_dump_json() for term in ("hr_emp", "raw_restricted"))


def test_snapshot_binds_masked_and_unmasked_edges_to_the_correct_type() -> None:
    s = catalog()
    s = s.model_copy(
        update={
            "bindings": (
                s.bindings[0].model_copy(update={"masking_pushed_down": False}),
                s.bindings[1],
            )
        }
    )
    g = SVC.query_subgraph(s, user("hr", level=RESTRICTED), HR, TRACE, LineageDirection.UPSTREAM)
    assert len(g.edges) == 1 and g.edges[0].edge_type == LineageEdgeType.DERIVED_FROM


def test_registered_doc_and_metric_view_keep_business_identity() -> None:
    from services.control_plane.schemas.contracts import AssetType

    s = catalog()
    registered = asset("handbook").model_copy(update={"asset_type": AssetType.KNOWLEDGE_DOC})
    view = asset("rollup").model_copy(update={"asset_type": AssetType.METRIC_VIEW})
    raw = asset("source").model_copy(update={"asset_type": AssetType.WAREHOUSE_TABLE})
    s = s.model_copy(
        update={
            "assets": (*s.assets, registered, view, raw),
            "extra_edges": (edge(SALES, "rollup"), edge("source", SALES)),
        }
    )
    g = SVC.query_subgraph(s, user("sales"), SALES, TRACE)
    by_id = {n.node_id: n for n in g.nodes}
    assert by_id["handbook"].node_type == LineageNodeType.KNOWLEDGE_DOC
    assert by_id[opaque(TRACE, "source")].node_type == LineageNodeType.RAW_SOURCE
    assert by_id["rollup"].node_type == LineageNodeType.SEMANTIC_METRIC
    impact = SVC.analyze_impact(s, user("sales"), SALES, TRACE)
    assert impact.impacted_asset_ids == ("rollup",) and impact.impacted_metric_ids == (METRIC,)
