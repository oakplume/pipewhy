from array import array
import random

import pytest

from pipewhy.export import graph_text
from pipewhy.export.graph import _cycle_closers
from pipewhy.lineage import Evidence, EvidenceKind, LineageGraph, LineageIndex
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, lineage_query


def _compact(text):
    return "".join(text.splitlines())


@pytest.fixture
def selected_graph(lineage_graph, catalog):
    index = LineageIndex(
        lineage_graph(
            [1, 2, 3, 4],
            [
                (0, 1, 2, 0, 0, NULL_ID),
                (1, 1, 2, 2, 0, NULL_ID),
                (2, 2, 3, 1, 0, 0),
                (3, 3, 1, 0, 0, NULL_ID),
                (4, 3, 3, 0, 0, NULL_ID),
                (5, 1, 4, 0, 0, NULL_ID),
            ],
        )
    )
    return lineage_query(
        index,
        ArtifactSelector(artifact_id=1),
        depth=None,
        catalog=catalog(
            [(1, NULL_ID, "A"), (2, NULL_ID, "B"), (3, NULL_ID, "C"), (4, NULL_ID, "D")]
        ),
    )


def test_selected_cycles_self_loops_parallel_edges_and_transform_roles_remain_visible(
    selected_graph,
):
    text = graph_text(selected_graph)
    compact = _compact(text)
    assert _cycle_closers(selected_graph) == bytearray([0, 0, 0, 1, 1, 0])
    assert "Selected cycle-closing edges: 2; markers concern this page only" in compact
    assert 'node 1: "A" [name_id=0; selected root]' in compact
    assert 'edge 3: 3 "C" → 1 "A" [COPY (0)' in compact
    assert "cycle closes in selected page" in compact and "self-loop" in compact
    assert "parallel selected edge" in compact
    assert "TRANSFORM (1); evidence=0; transform=0" in compact
    assert "evidence unavailable" in compact
    assert selected_graph.query_id in compact
    assert "containment is separate" in text
    assert all(len(line) <= 100 for line in text.splitlines())


def test_diamond_cross_edges_are_not_false_cycles(lineage_graph):
    index = LineageIndex(
        lineage_graph(
            [1, 2, 3, 4],
            [
                (i, source, target, 0, 0, NULL_ID)
                for i, (source, target) in enumerate([(1, 2), (1, 3), (2, 4), (3, 4)])
            ],
        )
    )
    page = lineage_query(index, ArtifactSelector(artifact_id=1), depth=None)
    assert _cycle_closers(page) == bytearray(4)
    assert "Selected cycle-closing edges: 0" in _compact(graph_text(page))


@pytest.mark.parametrize("seed", range(16))
def test_selected_dfs_markers_agree_with_independent_transitive_closure(
    lineage_graph, seed
):
    rng = random.Random(seed)
    pairs = [(rng.randrange(8), rng.randrange(8)) for _ in range(20)]
    index = LineageIndex(
        lineage_graph(
            range(8),
            [
                (i, source, target, 0, 0, NULL_ID)
                for i, (source, target) in enumerate(pairs)
            ],
        )
    )
    page = lineage_query(index, ArtifactSelector(artifact_id=0), depth=None)
    reachable = [[False] * 8 for _ in range(8)]
    for source, target in zip(
        page.columns["source_id"], page.columns["target_id"], strict=True
    ):
        reachable[source][target] = True
    for intermediate in range(8):
        for source in range(8):
            for target in range(8):
                reachable[source][target] |= (
                    reachable[source][intermediate] and reachable[intermediate][target]
                )
    marked = [
        (page.columns["source_id"][row], page.columns["target_id"][row])
        for row, flag in enumerate(_cycle_closers(page))
        if flag
    ]
    assert all(reachable[target][source] for source, target in marked)
    for vertex in page.node_ids:
        if reachable[vertex][vertex]:
            assert any(
                reachable[vertex][source] and reachable[source][vertex]
                for source, _ in marked
            )


def test_page_without_returned_cycle_edges_cannot_certify_whole_graph_acyclic(
    lineage_graph,
):
    index = LineageIndex(
        lineage_graph(
            [1, 2, 3],
            [
                (0, 1, 2, 0, 0, NULL_ID),
                (1, 2, 3, 0, 0, NULL_ID),
                (2, 3, 1, 0, 0, NULL_ID),
            ],
        )
    )
    first = lineage_query(index, ArtifactSelector(artifact_id=1), depth=None, limit=2)
    last = lineage_query(
        index,
        ArtifactSelector(artifact_id=1),
        depth=None,
        limit=2,
        cursor=first.next_cursor,
    )
    for page in (first, last):
        text = _compact(graph_text(page))
        assert "Selected cycle-closing edges: 0; markers concern this page only" in text
        assert "A page can omit other paths or connecting edges" in text
    last_text = _compact(graph_text(last))
    assert "Returned 1; matching total 3; start 2; more False" in last_text
    assert "edge 2:" in last_text and "edge 0:" not in last_text


def test_deep_cycle_is_iterative_and_preserves_actual_closing_edge(lineage_graph):
    pairs = [(i, i + 1) for i in range(1500)] + [(1500, 0)]
    index = LineageIndex(
        lineage_graph(
            range(1501),
            [
                (i, source, target, 0, 0, NULL_ID)
                for i, (source, target) in enumerate(pairs)
            ],
        )
    )
    page = lineage_query(index, ArtifactSelector(artifact_id=0), depth=None, limit=2000)
    closers = _cycle_closers(page)
    assert sum(closers) == 1 and closers[1500] == 1
    text = _compact(graph_text(page))
    assert "Selected cycle-closing edges: 1" in text
    assert "edge 1500: 1500 [name unavailable] → 0 [name unavailable]" in text


def test_ascii_escaped_and_empty_labels_and_available_provenance(
    lineage_graph, catalog
):
    index = LineageIndex(lineage_graph([1, 2], [(0, 1, 2, 0, 0, NULL_ID)]))
    evidence = (Evidence(0, EvidenceKind.DECLARED, "fixture", "declarations-v1", True),)
    page = lineage_query(
        index,
        ArtifactSelector(artifact_id=1),
        catalog=catalog([(1, NULL_ID, ""), (2, NULL_ID, "é\n\\N")]),
        evidence=evidence,
    )
    text = graph_text(page, ascii_only=True)
    assert text.isascii() and " -> " in text
    assert 'node 1: ""' in text and "\\u00e9\\n\\\\N" in text
    assert "evidence payloads AVAILABLE" in _compact(text)
    assert "evidence unavailable" not in text
    assert "evidence[0].timing_known = false" in text


def test_unavailable_selection_and_known_isolated_root_are_distinct(lineage_graph):
    index = LineageIndex(lineage_graph([1], []))
    unknown = graph_text(lineage_query(index, ArtifactSelector(artifact_id=9)))
    isolated = graph_text(lineage_query(index, ArtifactSelector(artifact_id=1)))
    assert "UNAVAILABLE" in unknown and "node 1:" not in unknown
    assert "node 1:" in isolated and "Returned 0; matching total 0" in _compact(
        isolated
    )


def test_missing_evidence_does_not_mark_available_lower_id_payloads_unavailable(
    lineage_graph,
):
    base = lineage_graph(
        [1, 2, 3], [(0, 1, 2, 0, 0, NULL_ID), (1, 2, 3, 0, 0, NULL_ID)]
    )
    graph = LineageGraph(
        base.context,
        base.sorted_ids,
        {**base.columns, "evidence_id": array("Q", [0, 1])},
        evidence_ids=array("Q", [0, 1]),
        transform_ids=base.transform_ids,
    )
    page = lineage_query(
        LineageIndex(graph),
        ArtifactSelector(artifact_id=1),
        depth=None,
        evidence=(
            Evidence(0, EvidenceKind.DECLARED, "fixture", "declarations-v1", True),
        ),
    )
    lines = graph_text(page, width=240).splitlines()
    assert "evidence unavailable" not in next(
        line for line in lines if line.startswith("edge 0:")
    )
    assert "evidence unavailable" in next(
        line for line in lines if line.startswith("edge 1:")
    )


def test_exact_output_budget_has_no_shortened_success(selected_graph):
    expected = graph_text(selected_graph, width=40)
    assert (
        graph_text(selected_graph, width=40, max_bytes=len(expected.encode("utf-8")))
        == expected
    )
    with pytest.raises(ValueError, match="max_bytes"):
        graph_text(
            selected_graph, width=40, max_bytes=len(expected.encode("utf-8")) - 1
        )


@pytest.mark.parametrize(
    "change,message",
    [
        ("columns", "equal lengths"),
        ("names", "parallel name IDs"),
        ("order", "unique sorted"),
        ("endpoint", "selected node IDs"),
    ],
)
def test_invalid_caller_constructed_selected_graphs_reject(
    selected_graph, change, message
):
    page = selected_graph
    if change == "columns":
        page = page._replace(
            columns={**page.columns, "source_id": page.columns["source_id"][:1]}
        )
    elif change == "names":
        page = page._replace(node_name_ids=page.node_name_ids[:1])
    elif change == "order":
        page = page._replace(
            node_ids=memoryview(array("Q", reversed(page.node_ids)).tobytes()).cast("Q")
        )
    else:
        targets = array("Q", page.columns["target_id"])
        targets[0] = 99
        page = page._replace(
            columns={
                **page.columns,
                "target_id": memoryview(targets.tobytes()).cast("Q"),
            }
        )
    with pytest.raises(ValueError, match=message):
        graph_text(page)


@pytest.mark.parametrize("invalid", [None, object(), {}, []])
def test_original_sources_are_not_graph_text_inputs(invalid):
    with pytest.raises(TypeError, match="LineagePage"):
        graph_text(invalid)
