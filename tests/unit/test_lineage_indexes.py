from array import array

import pytest

from pipewhy.lineage import LineageContext, LineageGraph, LineageIndex
from pipewhy.model.tables import NULL_ID


def _graph(identifiers, edges):
    columns = {
        name: array(
            "B" if name == "relation_id" else "Q", (row[index] for row in edges)
        )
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
    return LineageGraph(
        LineageContext("fixture", "declarations-v1", "all", "COMPLETE_WITHIN_SCOPE"),
        array("Q", identifiers),
        columns,
        evidence_ids=array("Q", [0]),
        transform_ids=array("Q"),
    )


def test_forward_reverse_csr_retain_original_edge_positions_and_parallel_edges():
    graph = _graph(
        [3, 1, 2, 4],
        [
            (9, 2, 3, 0, 0, NULL_ID),
            (4, 1, 2, 0, 0, NULL_ID),
            (2, 2, 1, 2, 0, NULL_ID),
            (7, 1, 2, 0, 0, NULL_ID),
            (1, 3, 3, 2, 0, NULL_ID),
        ],
    )
    index = LineageIndex(graph)
    assert index.graph is graph
    assert graph.sorted_ids.tolist() == [1, 2, 3, 4]
    assert index.forward.offsets.tolist() == [0, 2, 4, 5, 5]
    assert index.forward.edge_indices.tolist() == [1, 3, 0, 2, 4]
    assert index.reverse.offsets.tolist() == [0, 1, 3, 5, 5]
    assert index.reverse.edge_indices.tolist() == [2, 1, 3, 0, 4]
    assert graph.columns["edge_id"].tolist() == [9, 4, 2, 7, 1]
    assert [graph.columns["edge_id"][row] for row in index.forward.edge_indices] == [
        4,
        7,
        9,
        2,
        1,
    ]


@pytest.mark.parametrize("identifiers", [[], [3, 1, 2]])
def test_empty_edge_inventory_retains_isolated_vertices(identifiers):
    index = LineageIndex(_graph(identifiers, []))
    for adjacency in (index.forward, index.reverse):
        assert adjacency.offsets.tolist() == [0] * (len(identifiers) + 1)
        assert adjacency.edge_indices.tolist() == []


def test_sparse_uint64_ids_are_not_array_offsets():
    maximum = NULL_ID - 1
    graph = _graph(
        [maximum, 0, 2**63 + 1],
        [(8, maximum, 0, 0, 0, NULL_ID), (2, 0, 2**63 + 1, 0, 0, NULL_ID)],
    )
    index = LineageIndex(graph)
    assert graph.sorted_ids.tolist() == [0, 2**63 + 1, maximum]
    assert index.forward.offsets.tolist() == [0, 1, 1, 2]
    assert index.forward.edge_indices.tolist() == [1, 0]
    assert index.reverse.offsets.tolist() == [0, 1, 2, 2]
    assert index.reverse.edge_indices.tolist() == [0, 1]


def test_index_buffers_have_immutable_owners_and_properties():
    index = LineageIndex(_graph([1, 2], [(0, 1, 2, 0, 0, NULL_ID)]))
    for adjacency in (index.forward, index.reverse):
        for values in adjacency:
            assert values.format == "Q"
            assert values.ndim == 1 and values.c_contiguous and values.readonly
            assert type(values.obj) is bytes
            with pytest.raises(TypeError):
                values[0] = 99
    with pytest.raises(AttributeError):
        setattr(index, "forward", index.reverse)


@pytest.mark.parametrize("invalid", [None, {}, array("Q")])
def test_index_requires_validated_graph(invalid):
    with pytest.raises(TypeError, match="validated LineageGraph"):
        LineageIndex(invalid)
