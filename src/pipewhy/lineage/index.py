"""Owned forward/reverse CSR positions over a validated, stable lineage graph."""

from array import array
from bisect import bisect_left
from typing import NamedTuple

from pipewhy.lineage.graph import LineageGraph


class Adjacency(NamedTuple):
    offsets: memoryview
    edge_indices: memoryview


def _adjacency(identifiers, endpoints) -> Adjacency:
    offsets = array("Q", [0]) * (len(identifiers) + 1)
    for endpoint in endpoints:
        offsets[bisect_left(identifiers, endpoint) + 1] += 1
    for vertex in range(1, len(offsets)):
        offsets[vertex] += offsets[vertex - 1]
    cursors = offsets[:-1]
    edge_indices = array("Q", [0]) * len(endpoints)
    for row, endpoint in enumerate(endpoints):
        vertex = bisect_left(identifiers, endpoint)
        edge_indices[cursors[vertex]] = row
        cursors[vertex] += 1
    return Adjacency(
        memoryview(offsets.tobytes()).cast("Q"),
        memoryview(edge_indices.tobytes()).cast("Q"),
    )


class LineageIndex:
    """Retain the graph owner; its source aliases stay stable for this index's lifetime."""

    __slots__ = ("_graph", "_forward", "_reverse", "_edge_order")

    def __init__(self, graph: LineageGraph):
        if type(graph) is not LineageGraph:
            raise TypeError("Lineage indexes require a validated LineageGraph")
        self._graph = graph
        self._forward = _adjacency(graph.sorted_ids, graph.columns["source_id"])
        self._reverse = _adjacency(graph.sorted_ids, graph.columns["target_id"])
        self._edge_order = memoryview(
            array(
                "Q",
                sorted(
                    range(graph.edge_count), key=graph.columns["edge_id"].__getitem__
                ),
            ).tobytes()
        ).cast("Q")

    @property
    def graph(self) -> LineageGraph:
        return self._graph

    @property
    def forward(self) -> Adjacency:
        return self._forward

    @property
    def reverse(self) -> Adjacency:
        return self._reverse

    @property
    def edge_order(self) -> memoryview:
        return self._edge_order
