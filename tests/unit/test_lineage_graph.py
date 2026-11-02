from array import array
from dataclasses import replace
from pathlib import Path

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.lineage import LineageContext, LineageGraph, Relation
from pipewhy.model.tables import NULL_ID

CONTEXT = LineageContext("fixture", "declarations-v1", "all", "COMPLETE_WITHIN_SCOPE")


def _edges(rows):
    return {
        name: array("B" if name == "relation_id" else "Q", (row[index] for row in rows))
        for index, name in enumerate(
            (
                "edge_id",
                "source_id",
                "target_id",
                "relation_id",
                "evidence_id",
                "transform_id",
            )
        )
    }


def _graph(rows, *, context=CONTEXT, artifacts=None, evidence=None, transforms=None):
    return LineageGraph(
        context,
        array("Q", [3, 1, 2]) if artifacts is None else artifacts,
        _edges(rows),
        evidence_ids=array("Q", [0, 1]) if evidence is None else evidence,
        transform_ids=array("Q", [0]) if transforms is None else transforms,
    )


def test_valid_graph_preserves_original_rows_and_separate_sorted_ids():
    graph = _graph([(9, 1, 2, 0, 0, NULL_ID), (3, 2, 3, 1, 1, 0)])
    assert graph.context is CONTEXT
    assert graph.artifact_ids.tolist() == [3, 1, 2]
    assert graph.sorted_ids.tolist() == [1, 2, 3]
    assert graph.columns["edge_id"].tolist() == [9, 3]
    assert graph.columns["relation_id"].tolist() == [Relation.COPY, Relation.TRANSFORM]
    assert graph.evidence_ids.tolist() == [0, 1]
    assert graph.transform_ids.tolist() == [0]
    assert graph.edge_count == 2
    assert graph.sorted_ids.readonly
    assert all(column.readonly for column in graph.columns.values())
    with pytest.raises(TypeError):
        graph.columns["edge_id"][0] = 7
    with pytest.raises(TypeError):
        graph.columns["edge_id"] = memoryview(array("Q"))
    with pytest.raises(AttributeError):
        graph.context = CONTEXT


def test_cycles_self_edges_parallel_edges_and_derived_relations_are_valid():
    graph = _graph(
        [
            (0, 1, 2, 0, 0, NULL_ID),
            (1, 2, 1, 2, 1, NULL_ID),
            (2, 1, 1, 2, 0, 0),
            (3, 1, 2, 0, 1, NULL_ID),
        ]
    )
    assert graph.edge_count == 4
    assert graph.columns["source_id"].tolist() == [1, 2, 1, 1]


@pytest.mark.parametrize(
    "rows,message",
    [
        ([(0, 1, 99, 0, 0, NULL_ID)], "Dangling"),
        ([(0, 99, 2, 0, 0, NULL_ID)], "Dangling"),
        ([(0, 1, 2, 0, 99, NULL_ID)], "Dangling"),
        ([(0, 1, 2, 1, 0, 99)], "Dangling"),
        ([(0, 1, 2, 3, 0, NULL_ID)], "Unknown lineage relation"),
        ([(0, 1, 2, 0, 0, 0)], "incompatible transform"),
        ([(0, 1, 2, 1, 0, NULL_ID)], "incompatible transform"),
        ([(NULL_ID, 1, 2, 0, 0, NULL_ID)], "null sentinel"),
        ([(0, 1, 2, 0, 0, NULL_ID), (0, 2, 3, 0, 1, NULL_ID)], "duplicate"),
    ],
)
def test_bad_edges_fail_in_shared_c1_validation(rows, message):
    with pytest.raises(ValueError, match=message):
        _graph(rows)


@pytest.mark.parametrize("role", ["artifacts", "evidence", "transforms"])
@pytest.mark.parametrize(
    "source,error",
    [
        (array("Q", [0, 0]), ValueError),
        (array("Q", [NULL_ID]), ValueError),
        (array("I", [0]), TypeError),
    ],
)
def test_identity_contexts_validate_even_for_empty_graphs(role, source, error):
    with pytest.raises(error):
        _graph([], **{role: source})


@pytest.mark.parametrize(
    "changes",
    [
        {"source_namespace": ""},
        {"source_version": 1},
        {"scope": None},
        {"coverage": "COMPLETE"},
        {"failures": []},
        {"failures": ("FAILED",)},
        {"coverage": "PARTIAL"},
        {"coverage": "UNKNOWN"},
        {"coverage": "PARTIAL", "failures": ("",)},
        {"coverage": "PARTIAL", "failures": (1,)},
        {"snapshot_id": "invalid"},
    ],
)
def test_invalid_lineage_context_does_not_claim_complete_evidence(changes):
    with pytest.raises(ValueError):
        replace(CONTEXT, **changes)


def test_empty_partial_graph_retains_coverage_failure_and_snapshot():
    context = replace(
        CONTEXT,
        coverage="PARTIAL",
        failures=("SOURCE_UNAVAILABLE",),
        snapshot_id="a" * 32,
    )
    graph = _graph(
        [],
        context=context,
        artifacts=array("Q"),
        evidence=array("Q"),
        transforms=array("Q"),
    )
    assert graph.edge_count == 0
    assert graph.context.failures == ("SOURCE_UNAVAILABLE",)
    assert graph.context.snapshot_id == "a" * 32
    assert graph.sorted_ids.tolist() == []


@pytest.mark.parametrize("invalid", [None, "fixture", {}])
def test_graph_requires_explicit_context(invalid):
    with pytest.raises(TypeError, match="LineageContext"):
        _graph([], context=invalid)


def test_fixture_declared_edges_validate_without_inventing_operation_evidence():
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    result = adapter.lineage()
    graph = LineageGraph(
        LineageContext(
            result.namespace, "fixture-declarations-v1", "0", result.coverage
        ),
        array("Q", [0, 1, 2, 3, 4]),
        result.edges,
        evidence_ids=array("Q", [0, 1, 2]),
        transform_ids=array("Q", [0]),
    )
    assert graph.columns["source_id"].tolist() == [1, 2, 2]
    assert graph.columns["target_id"].tolist() == [2, 3, 4]
    assert graph.context.source_version == "fixture-declarations-v1"
    assert graph.context.snapshot_id is None
