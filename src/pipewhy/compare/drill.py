"""Select retained historical detail without consulting a live source."""

from array import array
from enum import StrEnum
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, RESOLUTIONS, Reason, eligibility
from pipewhy.compare.hierarchy import _position, _select_rows, compare
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import ComparisonResult, Flags
from pipewhy.model.tables import NULL_ID


class Availability(StrEnum):
    AVAILABLE = "AVAILABLE"
    UNAVAILABLE = "UNAVAILABLE"


class DrillResult(NamedTuple):
    before: ComparisonContext
    after: ComparisonContext
    artifact_id: int
    resolution: str
    status: Availability
    reason: Reason
    comparison: ComparisonResult | None


def _descendants(result: ComparisonResult, selected: int) -> bytearray:
    identifiers = result.columns["artifact_id"]
    parents = array(
        "Q", (_position(identifiers, parent) for parent in result.columns["parent_id"])
    )
    membership = bytearray(len(identifiers))
    membership[selected] = 2
    for start in range(len(identifiers)):
        current = start
        path = array("Q")
        while current != NULL_ID and membership[current] == 0:
            path.append(current)
            current = parents[current]
        inside = current != NULL_ID and membership[current] == 2
        for index in path:
            membership[index] = 2 if inside else 1
    return membership


def drill_down(
    before: ArtifactObservations,
    after: ArtifactObservations,
    artifact_id: int,
    *,
    resolution: str,
) -> DrillResult:
    if type(artifact_id) is not int or not 0 <= artifact_id < NULL_ID:
        raise ValueError("Drill selection must be a non-sentinel uint64 ID")
    context_reason = eligibility(before.context, after.context, resolution=resolution)
    reason = Reason.NONE
    if context_reason in (Reason.NAMESPACE_MISMATCH, Reason.SCOPE_MISMATCH):
        reason = context_reason
    rank = RESOLUTIONS[resolution]
    if reason is Reason.NONE and rank > min(
        RESOLUTIONS[before.context.resolution], RESOLUTIONS[after.context.resolution]
    ):
        reason = Reason.RESOLUTION_UNAVAILABLE
    if reason is not Reason.NONE:
        return DrillResult(
            before.context,
            after.context,
            artifact_id,
            resolution,
            Availability.UNAVAILABLE,
            reason,
            None,
        )
    full = compare(before, after, resolution=resolution)
    selected = _position(full.columns["artifact_id"], artifact_id)
    if selected == NULL_ID:
        return DrillResult(
            before.context,
            after.context,
            artifact_id,
            resolution,
            Availability.UNAVAILABLE,
            Reason.SELECTION_UNAVAILABLE,
            None,
        )
    membership = _descendants(full, selected)
    indices = array(
        "Q",
        (
            index
            for index, level in enumerate(full.columns["level"])
            if membership[index] == 2
            and (
                level == rank
                or (
                    full.columns["flags"][index] & Flags.LEVEL_CHANGED
                    and full.columns["before_index"][index] != NULL_ID
                    and before.columns["level"][full.columns["before_index"][index]]
                    == rank
                )
            )
        ),
    )
    if not indices and (
        not before.context.discovery_complete
        or not after.context.discovery_complete
        or before.context.capture_failures
        or after.context.capture_failures
    ):
        return DrillResult(
            before.context,
            after.context,
            artifact_id,
            resolution,
            Availability.UNAVAILABLE,
            Reason.SELECTION_UNAVAILABLE,
            None,
        )
    return DrillResult(
        before.context,
        after.context,
        artifact_id,
        resolution,
        Availability.AVAILABLE,
        Reason.NONE,
        _select_rows(full, indices, resolution=resolution),
    )
