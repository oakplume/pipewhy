"""Derive parent states over a flat historical forest without discarding uncertainty."""

from array import array
from bisect import bisect_left

from pipewhy.compare.classify import classify
from pipewhy.compare.context import RESOLUTIONS, Reason, eligibility
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import (
    BYTE_COLUMNS,
    ComparisonResult,
    Flags,
    Status,
    freeze_columns,
    summarize,
)
from pipewhy.model.tables import NULL_ID

SUBTREE_FLAGS = (
    Flags.SUBTREE_UNKNOWN | Flags.SUBTREE_INCOMPARABLE | Flags.SUBTREE_CHANGED
)


def _copy_columns(
    result: ComparisonResult, indices: array[int]
) -> dict[str, array[int]]:
    return {
        name: array(
            "B" if name in BYTE_COLUMNS else "Q", (values[index] for index in indices)
        )
        for name, values in result.columns.items()
    }


def _position(identifiers, identifier):
    index = bisect_left(identifiers, identifier)
    return (
        index
        if index < len(identifiers) and identifiers[index] == identifier
        else NULL_ID
    )


def _select_rows(
    result: ComparisonResult, indices: array[int], *, resolution: str
) -> ComparisonResult:
    columns = _copy_columns(result, indices)
    for row, parent in enumerate(columns["parent_id"]):
        if _position(columns["artifact_id"], parent) == NULL_ID:
            columns["parent_id"][row] = NULL_ID
    overall, reason = summarize(columns, result.before, result.after)
    context_reason = eligibility(result.before, result.after)
    if context_reason is not Reason.NONE:
        overall, reason = Status.INCOMPARABLE, context_reason
    return ComparisonResult(
        result.before,
        result.after,
        overall,
        reason,
        freeze_columns(columns),
        resolution,
    )


def aggregate_hierarchy(result: ComparisonResult) -> ComparisonResult:
    if eligibility(result.before, result.after) is not Reason.NONE:
        return result
    columns = _copy_columns(
        result, array("Q", range(len(result.columns["artifact_id"])))
    )
    identifiers = columns["artifact_id"]
    parents = array("Q")
    remaining = array("Q", [0]) * len(identifiers)
    for parent in columns["parent_id"]:
        index = _position(identifiers, parent)
        if parent != NULL_ID and index == NULL_ID:
            raise ValueError("Comparison hierarchy has a dangling parent")
        parents.append(index)
        if index != NULL_ID:
            remaining[index] += 1
    complete_inventory = (
        result.before.discovery_complete and result.after.discovery_complete
    )
    capture_failed = bool(
        result.before.capture_failures or result.after.capture_failures
    )
    for row in range(len(identifiers)):
        status, reason = Status(columns["status"][row]), Reason(columns["reason"][row])
        level = columns["level"][row]
        if level == 0 and status is Status.UNKNOWN and reason is Reason.NOT_CAPTURED:
            if capture_failed:
                reason = Reason.CAPTURE_INCOMPLETE
            else:
                status, reason = Status.SAME, Reason.CONTAINER_SAME
        if status is Status.SAME and level < RESOLUTIONS[result.resolution]:
            if not complete_inventory:
                status, reason = Status.UNKNOWN, Reason.DISCOVERY_INCOMPLETE
            elif capture_failed:
                status, reason = Status.UNKNOWN, Reason.CAPTURE_INCOMPLETE
        columns["status"][row], columns["reason"][row] = status, reason
        if status is Status.UNKNOWN:
            columns["flags"][row] |= Flags.SUBTREE_UNKNOWN
        elif status is Status.INCOMPARABLE:
            columns["flags"][row] |= Flags.SUBTREE_INCOMPARABLE
        elif status in (Status.CHANGED, Status.ADDED, Status.REMOVED):
            columns["flags"][row] |= Flags.SUBTREE_CHANGED
    queue = array("Q", (index for index, count in enumerate(remaining) if count == 0))
    head = 0
    while head < len(queue):
        child = queue[head]
        head += 1
        parent = parents[child]
        if parent == NULL_ID:
            continue
        child_status, parent_status = Status(columns["status"][child]), Status(
            columns["status"][parent]
        )
        columns["flags"][parent] |= columns["flags"][child] & SUBTREE_FLAGS
        if parent_status not in (Status.ADDED, Status.REMOVED, Status.CHANGED):
            if child_status in (Status.CHANGED, Status.ADDED, Status.REMOVED):
                columns["status"][parent], columns["reason"][parent] = (
                    Status.CHANGED,
                    Reason.CHILD_CHANGED,
                )
            elif (
                child_status is Status.INCOMPARABLE
                and parent_status is not Status.INCOMPARABLE
            ):
                columns["status"][parent], columns["reason"][parent] = (
                    Status.INCOMPARABLE,
                    Reason.CHILD_INCOMPARABLE,
                )
            elif child_status is Status.UNKNOWN and parent_status is Status.SAME:
                columns["status"][parent], columns["reason"][parent] = (
                    Status.UNKNOWN,
                    Reason.CHILD_UNKNOWN,
                )
        remaining[parent] -= 1
        if remaining[parent] == 0:
            queue.append(parent)
    if head != len(identifiers):
        raise ValueError("Comparison hierarchy has a cycle")
    overall, reason = summarize(columns, result.before, result.after)
    return ComparisonResult(
        result.before,
        result.after,
        overall,
        reason,
        freeze_columns(columns),
        result.resolution,
    )


def compare(
    before: ArtifactObservations,
    after: ArtifactObservations,
    *,
    resolution: str = "dataset",
) -> ComparisonResult:
    context_reason = eligibility(before.context, after.context, resolution=resolution)
    direct = classify(before, after)
    if context_reason is Reason.RESOLUTION_UNAVAILABLE:
        selected = _select_rows(direct, array("Q"), resolution=resolution)
        return selected._replace(
            overall=Status.UNKNOWN, reason=Reason.RESOLUTION_UNAVAILABLE
        )
    rank = RESOLUTIONS[resolution]
    indices = array(
        "Q",
        (
            index
            for index, level in enumerate(direct.columns["level"])
            if level <= rank
            or (
                direct.columns["flags"][index] & Flags.LEVEL_CHANGED
                and direct.columns["before_index"][index] != NULL_ID
                and before.columns["level"][direct.columns["before_index"][index]]
                <= rank
            )
        ),
    )
    return aggregate_hierarchy(_select_rows(direct, indices, resolution=resolution))
