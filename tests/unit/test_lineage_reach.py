from dataclasses import replace
import random

import pytest

from pipewhy.lineage import Direction, LineageIndex, Relation, reachable
from pipewhy.model.tables import NULL_ID


def _rows(edges):
    return [
        (index, source, target, kind, 0, 0 if kind == 1 else NULL_ID)
        for index, (source, target, kind) in enumerate(edges)
    ]


def test_branch_cycle_parallel_self_edges_are_unique_and_exclude_containment(
    lineage_graph,
):
    edges = [(1, 2, 0), (2, 3, 1), (2, 4, 0), (4, 1, 2), (1, 2, 0), (3, 3, 2)]
    index = LineageIndex(lineage_graph([0, 4, 3, 2, 1, 99], _rows(edges)))
    forward = reachable(index, 1)
    assert forward.artifact_ids.tolist() == [2, 3, 4]
    assert forward.start_id == 1 and forward.direction is Direction.FORWARD
    assert forward.context is index.graph.context
    assert forward.relations == tuple(Relation)
    assert not forward.include_self
    assert reachable(index, 1, include_self=True).artifact_ids.tolist() == [1, 2, 3, 4]
    assert reachable(index, 3, direction="reverse").artifact_ids.tolist() == [1, 2, 4]
    assert reachable(index, 0).artifact_ids.tolist() == []
    assert reachable(index, 99).artifact_ids.tolist() == []


@pytest.mark.parametrize("direction", list(Direction))
@pytest.mark.parametrize(
    "selected", [tuple(Relation), (Relation.COPY,), (Relation.TRANSFORM,), ()]
)
def test_seeded_traversal_matches_independent_fixed_point_graph_oracle(
    lineage_graph, direction, selected
):
    for seed in range(8):
        generator = random.Random(seed)
        identifiers = [0, 5, 19, 2**63 + 1, NULL_ID - 1, 47]
        edges = [
            (
                generator.choice(identifiers),
                generator.choice(identifiers),
                generator.randrange(3),
            )
            for _ in range(22)
        ]
        index = LineageIndex(lineage_graph(identifiers, _rows(edges)))
        start = generator.choice(identifiers)
        oriented = [
            (
                (target, source, kind)
                if direction is Direction.REVERSE
                else (source, target, kind)
            )
            for source, target, kind in edges
        ]
        expected = {start}
        while True:
            expanded = expected | {
                target
                for source, target, kind in oriented
                if source in expected and kind in selected
            }
            if expanded == expected:
                break
            expected = expanded
        result = reachable(index, start, direction=direction, relations=selected)
        assert result.artifact_ids.tolist() == sorted(expected - {start})


def test_filters_are_canonical_and_empty_filter_has_explicit_zero_hop_semantics(
    lineage_graph,
):
    index = LineageIndex(lineage_graph([1, 2, 3], _rows([(1, 2, 0), (2, 3, 1)])))
    result = reachable(index, 1, relations=iter((Relation.COPY, 0, Relation.COPY)))
    assert result.relations == (Relation.COPY,)
    assert result.artifact_ids.tolist() == [2]
    assert reachable(
        index, 1, relations=(), include_self=True
    ).artifact_ids.tolist() == [1]


def test_partial_inventory_keeps_failure_evidence_with_owned_readonly_results(
    lineage_graph,
):
    graph = lineage_graph([1, 2], _rows([(1, 2, 0)]))
    context = replace(graph.context, coverage="PARTIAL", failures=("EDGE_READ_FAILED",))
    result = reachable(
        LineageIndex(lineage_graph([1, 2], _rows([(1, 2, 0)]), context=context)), 1
    )
    assert result.context.coverage == "PARTIAL"
    assert result.context.failures == ("EDGE_READ_FAILED",)
    assert result.artifact_ids.tolist() == [2]
    assert result.artifact_ids.readonly and result.artifact_ids.c_contiguous
    assert type(result.artifact_ids.obj) is bytes
    with pytest.raises(TypeError):
        result.artifact_ids[0] = 99


def test_deep_chain_needs_no_python_recursion(lineage_graph):
    index = LineageIndex(
        lineage_graph(
            range(1501), _rows([(value, value + 1, 0) for value in range(1500)])
        )
    )
    assert reachable(index, 0).artifact_ids.tolist() == list(range(1, 1501))
    assert reachable(
        index, 1500, direction=Direction.REVERSE
    ).artifact_ids.tolist() == list(range(1500))


@pytest.mark.parametrize("invalid", [-1, True, NULL_ID, NULL_ID + 1, None, "1"])
def test_bad_start_ids_fail(lineage_graph, invalid):
    index = LineageIndex(lineage_graph([1], []))
    with pytest.raises(ValueError, match="non-sentinel uint64"):
        reachable(index, invalid)


@pytest.mark.parametrize("identifiers", [[], [1, 3]])
def test_unknown_start_is_not_a_known_empty_result(lineage_graph, identifiers):
    with pytest.raises(KeyError, match="outside the captured"):
        reachable(LineageIndex(lineage_graph(identifiers, [])), 2)


@pytest.mark.parametrize(
    "options",
    [
        {"direction": "sideways"},
        {"include_self": 1},
        {"relations": (True,)},
        {"relations": ("copy",)},
        {"relations": (3,)},
    ],
)
def test_bad_query_options_fail(lineage_graph, options):
    with pytest.raises(ValueError):
        reachable(LineageIndex(lineage_graph([1], [])), 1, **options)


@pytest.mark.parametrize("invalid", [None, {}, "graph"])
def test_reachability_requires_validated_index(invalid):
    with pytest.raises(TypeError, match="LineageIndex"):
        reachable(invalid, 1)
