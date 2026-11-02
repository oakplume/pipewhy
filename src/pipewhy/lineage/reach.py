"""Cycle-safe lineage traversal with explicit direction, filters and scope evidence."""

from array import array
from bisect import bisect_left
from collections.abc import Iterable
from enum import StrEnum
from typing import NamedTuple

from pipewhy.lineage.graph import LineageContext, Relation
from pipewhy.lineage.index import LineageIndex
from pipewhy.model.identities import require_id


class Direction(StrEnum):
    FORWARD = "forward"
    REVERSE = "reverse"


class Reachability(NamedTuple):
    context: LineageContext
    start_id: int
    direction: Direction
    relations: tuple[Relation, ...]
    include_self: bool
    artifact_ids: memoryview


def _relation_filter(relations):
    mask = 0
    for relation in relations:
        if type(relation) not in (int, Relation):
            raise ValueError("Lineage relation filters require integer codes")
        mask |= 1 << Relation(relation)
    return mask, tuple(relation for relation in Relation if mask & (1 << relation))


def _start_position(index, artifact_id):
    require_id(artifact_id, "Lineage start")
    identifiers = index.graph.sorted_ids
    start = bisect_left(identifiers, artifact_id)
    if start == len(identifiers) or identifiers[start] != artifact_id:
        raise KeyError(
            f"Artifact {artifact_id} is outside the captured lineage inventory"
        )
    return start


def _traverse(index, starts, direction, mask, *, max_depth=None, edge_mask=None):
    identifiers = index.graph.sorted_ids
    adjacency = index.reverse if direction is Direction.REVERSE else index.forward
    endpoints = index.graph.columns[
        "source_id" if direction is Direction.REVERSE else "target_id"
    ]
    kinds = index.graph.columns["relation_id"]
    visited = bytearray(len(identifiers))
    pending = array("Q")
    for start in starts:
        visited[start] = 1
        pending.append(start)
    depth = 0
    while pending and (max_depth is None or depth < max_depth):
        following = array("Q")
        for vertex in pending:
            for slot in range(adjacency.offsets[vertex], adjacency.offsets[vertex + 1]):
                row = adjacency.edge_indices[slot]
                if not mask & (1 << kinds[row]):
                    continue
                if edge_mask is not None:
                    edge_mask[row] = 1
                neighbor = bisect_left(identifiers, endpoints[row])
                if not visited[neighbor]:
                    visited[neighbor] = 1
                    following.append(neighbor)
        pending = following
        depth += 1
    return visited


def reachable(
    index: LineageIndex,
    artifact_id: int,
    *,
    direction: Direction | str = Direction.FORWARD,
    relations: Iterable[Relation | int] = (
        Relation.COPY,
        Relation.TRANSFORM,
        Relation.DERIVED,
    ),
    include_self: bool = False,
) -> Reachability:
    if type(index) is not LineageIndex:
        raise TypeError("Reachability requires a LineageIndex")
    if type(include_self) is not bool:
        raise ValueError("Lineage include_self must be boolean")
    direction = Direction(direction)
    mask, selected = _relation_filter(relations)
    start = _start_position(index, artifact_id)
    identifiers = index.graph.sorted_ids
    visited = _traverse(index, (start,), direction, mask)
    result = array(
        "Q",
        (
            identifier
            for vertex, identifier in enumerate(identifiers)
            if visited[vertex] and (include_self or vertex != start)
        ),
    )
    return Reachability(
        index.graph.context,
        artifact_id,
        direction,
        selected,
        include_self,
        memoryview(result.tobytes()).cast("Q"),
    )
