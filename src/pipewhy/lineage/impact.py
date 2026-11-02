"""Keep declared potential exposure separate from observed downstream changes."""

from array import array
from bisect import bisect_left
from collections.abc import Iterable, Mapping
from enum import IntFlag
from typing import NamedTuple

from pipewhy.compare.context import Reason, eligibility
from pipewhy.compare.results import Status, freeze_columns
from pipewhy.lineage.divergence import DivergenceResult
from pipewhy.lineage.graph import LineageContext, Relation
from pipewhy.lineage.index import LineageIndex
from pipewhy.lineage.reach import (
    Direction,
    _relation_filter,
    _start_position,
    _traverse,
)
from pipewhy.model.tables import NULL_ID


class ImpactFlags(IntFlag):
    POTENTIAL = 1 << 0
    OBSERVED_DOWNSTREAM_CHANGE = 1 << 1
    WITHOUT_OBSERVATION_ROW = 1 << 2
    GRAPH_INCOMPLETE = 1 << 3


class ImpactResult(NamedTuple):
    graph: LineageContext
    start_ids: memoryview
    relations: tuple[Relation, ...]
    include_starts: bool
    divergence: DivergenceResult | None
    columns: Mapping[str, memoryview]

    @property
    def potential_count(self) -> int:
        return len(self.columns["artifact_id"])

    @property
    def observed_changed_count(self) -> int:
        return sum(
            bool(flags & ImpactFlags.OBSERVED_DOWNSTREAM_CHANGE)
            for flags in self.columns["flags"]
        )


def impact(
    index: LineageIndex,
    start_ids: Iterable[int],
    *,
    divergence: DivergenceResult | None = None,
    relations: Iterable[Relation | int] = (
        Relation.COPY,
        Relation.TRANSFORM,
        Relation.DERIVED,
    ),
    include_starts: bool = False,
) -> ImpactResult:
    """Traverse once from all selected starts; count unique artifacts, not paths.

    A direct compatible historical value change is a separate observed label.
    Reachability plus change does not establish transmission or physical cause.
    """
    if type(index) is not LineageIndex:
        raise TypeError("Impact requires a LineageIndex")
    if type(include_starts) is not bool:
        raise ValueError("Impact include_starts must be boolean")
    if divergence is not None:
        if type(divergence) is not DivergenceResult:
            raise TypeError("Impact observations require a DivergenceResult or None")
        if divergence.graph != index.graph.context:
            raise ValueError("Impact and divergence must use the same lineage context")
    mask, selected = _relation_filter(relations)
    identifiers = index.graph.sorted_ids
    starts = bytearray(len(identifiers))
    positions = array("Q")
    for identifier in start_ids:
        position = _start_position(index, identifier)
        if not starts[position]:
            starts[position] = 1
            positions.append(position)
    visited = _traverse(index, positions, Direction.FORWARD, mask)
    columns = {
        name: array("B" if name in ("status", "reason") else "Q")
        for name in ("artifact_id", "comparison_index", "status", "reason", "flags")
    }
    comparison = divergence.comparison.columns if divergence is not None else None
    context_reason = (
        eligibility(divergence.comparison.before, divergence.comparison.after)
        if divergence is not None
        else Reason.NONE
    )
    for vertex, identifier in enumerate(identifiers):
        if not visited[vertex] or (starts[vertex] and not include_starts):
            continue
        row = NULL_ID
        status, reason = (
            (Status.INCOMPARABLE, context_reason)
            if context_reason is not Reason.NONE
            else (Status.UNKNOWN, Reason.SELECTION_UNAVAILABLE)
        )
        flags = ImpactFlags.POTENTIAL
        if comparison is not None:
            row = bisect_left(comparison["artifact_id"], identifier)
            if (
                row == len(comparison["artifact_id"])
                or comparison["artifact_id"][row] != identifier
            ):
                row = NULL_ID
            else:
                status, reason = comparison["status"][row], comparison["reason"][row]
                if status == Status.CHANGED and reason == Reason.VALUE_CHANGED:
                    flags |= ImpactFlags.OBSERVED_DOWNSTREAM_CHANGE
        if row == NULL_ID:
            flags |= ImpactFlags.WITHOUT_OBSERVATION_ROW
        if index.graph.context.coverage != "COMPLETE_WITHIN_SCOPE":
            flags |= ImpactFlags.GRAPH_INCOMPLETE
        for name, value in zip(
            columns, (identifier, row, status, reason, flags), strict=True
        ):
            columns[name].append(value)
    roots = array(
        "Q",
        (
            identifier
            for position, identifier in enumerate(identifiers)
            if starts[position]
        ),
    )
    return ImpactResult(
        index.graph.context,
        memoryview(roots.tobytes()).cast("Q"),
        selected,
        include_starts,
        divergence,
        freeze_columns(columns),
    )
