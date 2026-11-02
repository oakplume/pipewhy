from array import array
from dataclasses import replace
import random

import pytest

from pipewhy.compare import Availability
from pipewhy.lineage import (
    Direction,
    Evidence,
    EvidenceKind,
    LineageGraph,
    LineageIndex,
    Relation,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, QueryReason, lineage_query, snapshot_query


def _rows(pairs):
    return [
        (edge, source, target, kind, 0, 0 if kind == 1 else NULL_ID)
        for edge, source, target, kind in pairs
    ]


@pytest.fixture
def query_graph(lineage_graph):
    pairs = [
        (90, 1, 2, 0),
        (20, 1, 3, 1),
        (30, 2, 4, 2),
        (40, 3, 4, 0),
        (10, 4, 2, 0),
        (50, 4, 4, 0),
        (60, 5, 6, 0),
    ]
    return LineageIndex(lineage_graph([6, 1, 4, 2, 5, 3], _rows(pairs)))


@pytest.mark.parametrize(
    "depth,edges,nodes",
    [
        (0, [], [1]),
        (1, [20, 90], [1, 2, 3]),
        (2, [20, 30, 40, 90], [1, 2, 3, 4]),
        (3, [10, 20, 30, 40, 50, 90], [1, 2, 3, 4]),
        (None, [10, 20, 30, 40, 50, 90], [1, 2, 3, 4]),
        (NULL_ID, [10, 20, 30, 40, 50, 90], [1, 2, 3, 4]),
    ],
)
def test_minimum_hop_depth_preserves_parallel_paths_and_cycles(
    query_graph, depth, edges, nodes
):
    page = lineage_query(query_graph, ArtifactSelector(artifact_id=1), depth=depth)
    assert (
        page.availability is Availability.AVAILABLE and page.reason is QueryReason.NONE
    )
    assert page.schema_version == "1.0" and page.family == "lineage"
    assert page.columns["edge_id"].tolist() == edges
    assert page.node_ids.tolist() == nodes
    assert page.total_count == page.returned_count == len(edges)
    assert page.total_node_count == len(nodes) and page.scope_node_count == 6
    assert page.selected_artifact_id == 1 and page.direction is Direction.FORWARD
    assert page.depth == depth and page.relations == tuple(Relation)
    assert page.graph is query_graph.graph.context and page.next_cursor is None
    assert all(
        view.readonly and type(view.obj) is bytes
        for view in (
            *page.columns.values(),
            page.node_ids,
            page.node_name_ids,
            page.missing_evidence_ids,
        )
    )
    assert page.name_availability is Availability.UNAVAILABLE
    assert page.names_source is page.names_discovery_complete is None
    assert page.missing_name_count == len(nodes)
    assert page.missing_evidence_ids.tolist() == ([0] if edges else [])
    assert page.evidence_availability is (
        Availability.UNAVAILABLE if edges else Availability.AVAILABLE
    )
    assert query_graph.edge_order.readonly and type(query_graph.edge_order.obj) is bytes


def test_reverse_depth_and_relation_filter_are_explicit(query_graph):
    reverse = lineage_query(
        query_graph, ArtifactSelector(artifact_id=4), direction="reverse", depth=1
    )
    assert reverse.columns["edge_id"].tolist() == [30, 40, 50]
    assert (
        reverse.node_ids.tolist() == [2, 3, 4]
        and reverse.direction is Direction.REVERSE
    )
    copy = lineage_query(
        query_graph,
        ArtifactSelector(artifact_id=1),
        depth=None,
        relations=[0, Relation.COPY],
    )
    assert copy.columns["edge_id"].tolist() == [90] and copy.relations == (
        Relation.COPY,
    )
    none = lineage_query(query_graph, ArtifactSelector(artifact_id=1), relations=[])
    assert (
        none.node_ids.tolist() == [1] and none.total_count == 0 and none.relations == ()
    )


def test_page_nodes_are_bounded_related_endpoints_plus_the_selected_start(query_graph):
    first = lineage_query(
        query_graph, ArtifactSelector(artifact_id=1), depth=None, limit=1
    )
    assert first.columns["edge_id"].tolist() == [10] and first.node_ids.tolist() == [
        1,
        2,
        4,
    ]
    assert first.total_count == 6 and first.total_node_count == 4
    assert first.limit == 1 and first.max_label_bytes == 1048576 and first.truncated
    next_page = lineage_query(
        query_graph,
        ArtifactSelector(artifact_id=1),
        depth=None,
        limit=1,
        cursor=first.next_cursor,
    )
    assert next_page.columns["edge_id"].tolist() == [20]
    assert next_page.node_ids.tolist() == [1, 3]
    assert next_page.start == 1 and len(next_page.node_ids) <= 2 * next_page.limit + 1


def test_captured_names_and_declared_evidence_remain_distinct_from_verification(
    query_graph, catalog
):
    names = catalog([(index, NULL_ID, str(index)) for index in range(1, 7)])
    evidence = Evidence(
        0,
        EvidenceKind.DECLARED,
        "fixture",
        query_graph.graph.context.source_version,
        True,
    )
    page = lineage_query(
        query_graph, ArtifactSelector(name="1"), catalog=names, evidence=(evidence,)
    )
    assert page.selected_artifact_id == 1 and page.selection_diagnostics is not None
    assert page.names_source is names.metadata and page.names_discovery_complete
    assert (
        page.name_availability is Availability.AVAILABLE
        and page.missing_name_count == 0
    )
    assert [page.names.resolve(identifier) for identifier in page.node_name_ids] == [
        "1",
        "2",
        "3",
    ]
    assert (
        page.evidence == (evidence,)
        and page.evidence_availability is Availability.AVAILABLE
    )
    assert page.missing_evidence_ids.tolist() == []
    assert (
        page.evidence[0].kind is EvidenceKind.DECLARED
        and not page.evidence[0].timing_known
    )
    assert page.names_source.source_version != page.graph.source_version
    unknown = replace(
        evidence,
        kind=EvidenceKind.UNKNOWN,
        source_version=None,
        producer=None,
        complete=False,
        diagnostics=("UNKNOWN_PROVENANCE",),
    )
    uncertain = lineage_query(
        query_graph, ArtifactSelector(artifact_id=1), evidence=(unknown,)
    )
    assert uncertain.evidence_availability is Availability.AVAILABLE
    assert not uncertain.evidence[0].complete and uncertain.evidence[0].diagnostics == (
        "UNKNOWN_PROVENANCE",
    )


def test_unknown_start_is_unavailable_but_known_isolated_start_is_a_real_empty_set(
    query_graph, catalog
):
    unknown = lineage_query(query_graph, ArtifactSelector(artifact_id=99))
    assert (
        unknown.availability is Availability.UNAVAILABLE and unknown.total_count is None
    )
    assert unknown.total_node_count is None and unknown.selected_artifact_id == NULL_ID
    assert unknown.node_ids.tolist() == [] and unknown.next_cursor is None
    isolated = lineage_query(query_graph, ArtifactSelector(artifact_id=6))
    assert isolated.availability is Availability.AVAILABLE and isolated.total_count == 0
    assert isolated.total_node_count == 1 and isolated.node_ids.tolist() == [6]
    missing_names = lineage_query(query_graph, ArtifactSelector(name="6"))
    assert missing_names.reason is QueryReason.LABEL_CATALOG_UNAVAILABLE
    absent = lineage_query(
        query_graph,
        ArtifactSelector(name="absent"),
        catalog=catalog([(1, NULL_ID, "one")]),
    )
    assert (
        absent.availability is Availability.AVAILABLE
        and absent.reason is QueryReason.NO_MATCH
    )
    assert absent.total_count == 0 and absent.node_ids.tolist() == []


def test_ambiguous_and_partial_names_do_not_choose_a_graph_root(query_graph, catalog):
    duplicate = catalog([(1, NULL_ID, "same"), (2, NULL_ID, "same")])
    partial = catalog([(1, NULL_ID, "same")], complete=False)
    for names, reason in (
        (duplicate, QueryReason.AMBIGUOUS_SELECTION),
        (partial, QueryReason.SELECTION_UNAVAILABLE),
    ):
        page = lineage_query(query_graph, ArtifactSelector(name="same"), catalog=names)
        assert page.availability is Availability.UNAVAILABLE and page.reason is reason
        assert page.total_count is None and page.selection_diagnostics is not None


def test_partial_graph_is_still_qualified_when_local_edges_are_known(
    query_graph, lineage_graph
):
    context = replace(
        query_graph.graph.context, coverage="PARTIAL", failures=("UNREAD_BRANCH",)
    )
    index = LineageIndex(lineage_graph([1, 2], _rows([(9, 1, 2, 0)]), context=context))
    page = lineage_query(index, ArtifactSelector(artifact_id=1))
    assert page.availability is Availability.AVAILABLE and page.total_count == 1
    assert page.graph.coverage == "PARTIAL" and page.graph.failures == (
        "UNREAD_BRANCH",
    )


def test_label_budget_never_returns_a_partial_graph_or_silent_name_truncation(
    query_graph, catalog
):
    names = catalog([(1, NULL_ID, "one"), (2, NULL_ID, "two"), (3, NULL_ID, "three")])
    page = lineage_query(
        query_graph, ArtifactSelector(artifact_id=1), catalog=names, max_label_bytes=1
    )
    assert page.availability is page.name_availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.LABEL_BUDGET_EXCEEDED
    assert page.total_count == 2 and page.total_node_count == 3
    assert (
        page.returned_count == 0
        and page.node_ids.tolist() == []
        and page.next_cursor is None
    )


def test_missing_names_do_not_erase_known_lineage_edges(query_graph, catalog):
    names = catalog([(1, NULL_ID, "one")])
    page = lineage_query(query_graph, ArtifactSelector(artifact_id=1), catalog=names)
    assert page.returned_count == 2 and page.availability is Availability.AVAILABLE
    assert page.node_name_ids.tolist() == [0, NULL_ID, NULL_ID]
    assert (
        page.missing_name_count == 2
        and page.name_availability is Availability.UNAVAILABLE
    )


@pytest.mark.parametrize("seed", range(24))
def test_bounded_traversal_matches_independent_minimum_distance_oracle(
    lineage_graph, seed
):
    rng = random.Random(seed)
    pairs = [
        (100 + index, rng.randrange(8), rng.randrange(8), rng.randrange(3))
        for index in range(24)
    ]
    rng.shuffle(pairs)
    start, reverse = rng.randrange(8), bool(rng.randrange(2))
    depth = rng.choice([0, 1, 2, 3, None])
    relations = {kind for kind in range(3) if rng.randrange(2)}
    distance = {start: 0}
    while True:
        expanded = dict(distance)
        for _, source, target, kind in pairs:
            source, target = (target, source) if reverse else (source, target)
            if (
                kind in relations
                and source in distance
                and (depth is None or distance[source] < depth)
            ):
                proposed = distance[source] + 1
                expanded[target] = min(expanded.get(target, proposed), proposed)
        if expanded == distance:
            break
        distance = expanded
    expected = sorted(
        edge
        for edge, source, target, kind in pairs
        if kind in relations
        and (target if reverse else source) in distance
        and (depth is None or distance[target if reverse else source] < depth)
    )
    index = LineageIndex(lineage_graph(range(8), _rows(pairs)))
    page = lineage_query(
        index,
        ArtifactSelector(artifact_id=start),
        direction="reverse" if reverse else "forward",
        depth=depth,
        relations=relations,
    )
    assert page.columns["edge_id"].tolist() == expected
    assert page.total_node_count == len(distance)
    expected_nodes = {start} | {
        endpoint
        for edge, source, target, _ in pairs
        if edge in expected
        for endpoint in (source, target)
    }
    assert page.node_ids.tolist() == sorted(expected_nodes)


def test_deep_lineage_walk_has_no_python_recursion(lineage_graph):
    index = LineageIndex(
        lineage_graph(
            range(1501), _rows([(index, index, index + 1, 0) for index in range(1500)])
        )
    )
    page = lineage_query(index, ArtifactSelector(artifact_id=0), depth=None, limit=1)
    assert page.total_count == 1500 and page.total_node_count == 1501
    assert page.node_ids.tolist() == [0, 1]


@pytest.mark.parametrize(
    "change",
    [
        "depth",
        "direction",
        "relations",
        "catalog",
        "evidence",
        "limit",
        "budget",
        "selector",
        "family",
    ],
)
def test_lineage_cursors_bind_selection_context_and_payloads(
    query_graph, catalog, change
):
    selector = ArtifactSelector(artifact_id=1)
    evidence = Evidence(
        0,
        EvidenceKind.DECLARED,
        "fixture",
        query_graph.graph.context.source_version,
        True,
    )
    names = catalog([(index, NULL_ID, str(index)) for index in range(1, 7)])
    first = lineage_query(query_graph, selector, depth=None, limit=1)
    depth, direction, relations = None, "forward", tuple(Relation)
    selected_catalog, selected_evidence, limit, budget = None, (), 1, 1048576
    if change == "depth":
        depth = 2
    elif change == "direction":
        direction = "reverse"
    elif change == "relations":
        relations = (Relation.COPY,)
    elif change == "catalog":
        selected_catalog = names
    elif change == "evidence":
        selected_evidence = (evidence,)
    elif change == "limit":
        limit = 2
    elif change == "budget":
        budget = 99
    elif change == "selector":
        selector = ArtifactSelector(artifact_id=2)
    cursor = (
        snapshot_query(names, limit=1).next_cursor
        if change == "family"
        else first.next_cursor
    )
    with pytest.raises(ValueError, match="stale query cursor"):
        lineage_query(
            query_graph,
            selector,
            cursor=cursor,
            depth=depth,
            direction=direction,
            relations=relations,
            catalog=selected_catalog,
            evidence=selected_evidence,
            limit=limit,
            max_label_bytes=budget,
        )


@pytest.mark.parametrize("changes", [{"source_namespace": "other"}, {"scope": "other"}])
def test_wrong_name_scope_fails(query_graph, catalog, changes):
    with pytest.raises(ValueError, match="graph scope/snapshot"):
        lineage_query(
            query_graph,
            ArtifactSelector(artifact_id=1),
            catalog=catalog([(1, NULL_ID, "one")], changes=changes),
        )


def test_explicit_graph_snapshot_binding_is_enforced(
    query_graph, lineage_graph, catalog
):
    index = LineageIndex(
        lineage_graph(
            [1, 2],
            _rows([(9, 1, 2, 0)]),
            context=replace(query_graph.graph.context, snapshot_id="b" * 32),
        )
    )
    with pytest.raises(ValueError, match="graph scope/snapshot"):
        lineage_query(
            index,
            ArtifactSelector(artifact_id=1),
            catalog=catalog([(1, NULL_ID, "one")]),
        )
    matched = catalog([(1, NULL_ID, "one")], changes={"snapshot_id": "b" * 32})
    page = lineage_query(index, ArtifactSelector(artifact_id=1), catalog=matched)
    assert page.names_source is matched.metadata and page.selected_artifact_id == 1


def test_selected_evidence_and_input_order_survive_cursor_pagination(query_graph):
    graph = query_graph.graph
    columns = dict(graph.columns)
    columns["evidence_id"] = memoryview(
        array("Q", (1 if edge == 20 else 0 for edge in graph.columns["edge_id"]))
    )
    index = LineageIndex(
        LineageGraph(
            graph.context,
            graph.artifact_ids,
            columns,
            evidence_ids=array("Q", [0, 1]),
            transform_ids=graph.transform_ids,
        )
    )
    captured = tuple(
        Evidence(
            identifier,
            EvidenceKind.DECLARED,
            "fixture",
            graph.context.source_version,
            True,
        )
        for identifier in (0, 1)
    )
    selector = ArtifactSelector(artifact_id=1)
    first = lineage_query(index, selector, evidence=tuple(reversed(captured)), limit=1)
    second = lineage_query(
        index, selector, evidence=captured, limit=1, cursor=first.next_cursor
    )
    assert first.columns["edge_id"].tolist() == [20] and first.evidence == (
        captured[1],
    )
    assert second.columns["edge_id"].tolist() == [90] and second.evidence == (
        captured[0],
    )
    assert first.query_id == second.query_id
    assert (
        first.evidence_availability
        is second.evidence_availability
        is Availability.AVAILABLE
    )
    partial = lineage_query(index, selector, evidence=(captured[1],), limit=1)
    missing = lineage_query(
        index, selector, evidence=(captured[1],), limit=1, cursor=partial.next_cursor
    )
    assert partial.evidence_availability is Availability.AVAILABLE
    assert missing.evidence_availability is Availability.UNAVAILABLE
    assert missing.missing_evidence_ids.tolist() == [0] and missing.evidence == ()


@pytest.mark.parametrize("invalid", [None, object()])
def test_invalid_index_selector_and_catalog_fail(query_graph, invalid):
    with pytest.raises(TypeError, match="LineageIndex and ArtifactSelector"):
        lineage_query(invalid, ArtifactSelector(artifact_id=1))
    with pytest.raises(TypeError, match="LineageIndex and ArtifactSelector"):
        lineage_query(query_graph, invalid)
    if invalid is not None:
        with pytest.raises(TypeError, match="ArtifactCatalog"):
            lineage_query(query_graph, ArtifactSelector(artifact_id=1), catalog=invalid)


@pytest.mark.parametrize(
    "options",
    [
        {"depth": -1},
        {"depth": True},
        {"depth": NULL_ID + 1},
        {"direction": "sideways"},
        {"relations": [True]},
        {"max_label_bytes": 0},
        {"max_label_bytes": True},
    ],
)
def test_invalid_traversal_and_budget_options_fail(query_graph, options):
    with pytest.raises(ValueError):
        lineage_query(query_graph, ArtifactSelector(artifact_id=1), **options)


@pytest.mark.parametrize("case", ["duplicate", "unknown-id", "wrong-version"])
def test_evidence_payloads_must_bind_unique_graph_references(query_graph, case):
    evidence = Evidence(
        0,
        EvidenceKind.DECLARED,
        "fixture",
        query_graph.graph.context.source_version,
        True,
    )
    values = {
        "duplicate": (evidence, evidence),
        "unknown-id": (replace(evidence, evidence_id=7),),
        "wrong-version": (replace(evidence, source_version="old"),),
    }[case]
    with pytest.raises((ValueError, TypeError)):
        lineage_query(query_graph, ArtifactSelector(artifact_id=1), evidence=values)


@pytest.mark.parametrize("invalid", [[], (object(),)])
def test_evidence_container_and_element_types_fail(query_graph, invalid):
    with pytest.raises(TypeError, match="captured Evidence tuple"):
        lineage_query(query_graph, ArtifactSelector(artifact_id=1), evidence=invalid)
