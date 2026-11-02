"""Direct observation facts; hierarchy derivation is a separate comparison stage."""

from pipewhy.compare.alignment import align_artifacts
from pipewhy.compare.context import RESOLUTIONS, Reason, eligibility
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import (
    ComparisonResult,
    Flags,
    Status,
    empty_columns,
    freeze_columns,
    summarize,
)
from pipewhy.fingerprint.records import Mode
from pipewhy.model.tables import NULL_ID


def _classify_row(
    before: ArtifactObservations,
    after: ArtifactObservations,
    left: int,
    right: int,
    context_reason: Reason,
) -> tuple[Status, Reason]:
    if context_reason is not Reason.NONE:
        return Status.INCOMPARABLE, context_reason
    if (
        left != NULL_ID
        and right != NULL_ID
        and before.columns["level"][left] != after.columns["level"][right]
    ):
        return Status.INCOMPARABLE, Reason.LEVEL_CHANGED
    level = (
        after.columns["level"][right]
        if right != NULL_ID
        else before.columns["level"][left]
    )
    if level > min(
        RESOLUTIONS[before.context.resolution], RESOLUTIONS[after.context.resolution]
    ):
        return Status.UNKNOWN, Reason.RESOLUTION_UNAVAILABLE
    if left == NULL_ID or right == NULL_ID:
        if (
            not before.context.discovery_complete
            or not after.context.discovery_complete
        ):
            return Status.UNKNOWN, Reason.DISCOVERY_INCOMPLETE
        return (
            (Status.ADDED, Reason.PRESENCE_ADDED)
            if left == NULL_ID
            else (Status.REMOVED, Reason.PRESENCE_REMOVED)
        )
    if before.columns["parent_id"][left] != after.columns["parent_id"][right]:
        return Status.CHANGED, Reason.PARENT_CHANGED
    if level == 0:
        return Status.UNKNOWN, (
            Reason.NOT_CAPTURED
            if before.context.discovery_complete and after.context.discovery_complete
            else Reason.DISCOVERY_INCOMPLETE
        )
    return _compare_content(before, after, left, right)


def _compare_content(
    before: ArtifactObservations,
    after: ArtifactObservations,
    left: int,
    right: int,
) -> tuple[Status, Reason]:
    statuses = (
        before.columns["observation_status"][left],
        after.columns["observation_status"][right],
    )
    if 2 in statuses:
        return Status.UNKNOWN, Reason.READ_ERROR
    if 0 in statuses:
        return Status.UNKNOWN, Reason.NOT_CAPTURED
    if (
        not before.columns["read_complete"][left]
        or not after.columns["read_complete"][right]
    ):
        return Status.UNKNOWN, Reason.PARTIAL_READ
    previous, current = before._state(left), after._state(right)
    if (
        before.context.fingerprint.mode is Mode.ORDERED
        and previous.start != current.start
    ):
        return Status.INCOMPARABLE, Reason.ORDERED_OFFSET_MISMATCH
    return (
        (Status.SAME, Reason.NONE)
        if previous == current
        else (Status.CHANGED, Reason.VALUE_CHANGED)
    )


def _flags(
    before: ArtifactObservations,
    after: ArtifactObservations,
    left: int,
    right: int,
    status: Status,
    reason: Reason,
) -> int:
    flags = Flags(0)
    if before.context.discovery_complete:
        flags |= Flags.BEFORE_DISCOVERY_COMPLETE
    if after.context.discovery_complete:
        flags |= Flags.AFTER_DISCOVERY_COMPLETE
    for view, row, present, captured, complete, outside in (
        (
            before,
            left,
            Flags.BEFORE_PRESENT,
            Flags.BEFORE_CAPTURED,
            Flags.BEFORE_READ_COMPLETE,
            Flags.BEFORE_PARENT_OUTSIDE_SCOPE,
        ),
        (
            after,
            right,
            Flags.AFTER_PRESENT,
            Flags.AFTER_CAPTURED,
            Flags.AFTER_READ_COMPLETE,
            Flags.AFTER_PARENT_OUTSIDE_SCOPE,
        ),
    ):
        if row == NULL_ID:
            continue
        flags |= present
        if view.columns["observation_status"][row] == 1:
            flags |= captured
        if view.columns["read_complete"][row]:
            flags |= complete
        parent = view.columns["parent_id"][row]
        if parent != NULL_ID and view._position(parent) == NULL_ID:
            flags |= outside
        if view.columns["level"][row] > 0 and not view.columns["read_complete"][row]:
            flags |= Flags.SUBTREE_UNKNOWN
    if left != NULL_ID and right != NULL_ID:
        if before.columns["parent_id"][left] != after.columns["parent_id"][right]:
            flags |= Flags.PARENT_CHANGED
        if before.columns["level"][left] != after.columns["level"][right]:
            flags |= Flags.LEVEL_CHANGED
    if status is Status.UNKNOWN and not (
        reason is Reason.NOT_CAPTURED
        and (
            after.columns["level"][right]
            if right != NULL_ID
            else before.columns["level"][left]
        )
        == 0
    ):
        flags |= Flags.SUBTREE_UNKNOWN
    if status is Status.INCOMPARABLE:
        flags |= Flags.SUBTREE_INCOMPARABLE
    if status in (Status.CHANGED, Status.ADDED, Status.REMOVED):
        flags |= Flags.SUBTREE_CHANGED
    return int(flags)


def classify(
    before: ArtifactObservations, after: ArtifactObservations
) -> ComparisonResult:
    context_reason = eligibility(before.context, after.context)
    columns = empty_columns()
    resolution = max(
        (before.context.resolution, after.context.resolution),
        key=RESOLUTIONS.__getitem__,
    )
    if context_reason in (Reason.NAMESPACE_MISMATCH, Reason.SCOPE_MISMATCH):
        return ComparisonResult(
            before.context,
            after.context,
            Status.INCOMPARABLE,
            context_reason,
            freeze_columns(columns),
            resolution,
        )
    alignment = align_artifacts(
        before.columns["artifact_id"], after.columns["artifact_id"]
    )
    for identifier, left, right in zip(*alignment, strict=True):
        status, reason = _classify_row(before, after, left, right, context_reason)
        previous_parent = (
            before.columns["parent_id"][left] if left != NULL_ID else NULL_ID
        )
        current_parent = (
            after.columns["parent_id"][right] if right != NULL_ID else NULL_ID
        )
        owner, selected = (after, right) if right != NULL_ID else (before, left)
        parent = owner.columns["parent_id"][selected]
        parent = parent if owner._position(parent) != NULL_ID else NULL_ID
        row = (
            identifier,
            parent,
            previous_parent,
            current_parent,
            left,
            right,
            before.columns["observation_id"][left] if left != NULL_ID else NULL_ID,
            after.columns["observation_id"][right] if right != NULL_ID else NULL_ID,
            before.columns["observed_at_ns"][left] if left != NULL_ID else 0,
            after.columns["observed_at_ns"][right] if right != NULL_ID else 0,
            owner.columns["level"][selected],
            status,
            reason,
            _flags(before, after, left, right, status, reason),
        )
        for name, value in zip(columns, row, strict=True):
            columns[name].append(value)
    overall, overall_reason = summarize(columns, before.context, after.context)
    if context_reason is not Reason.NONE:
        overall, overall_reason = Status.INCOMPARABLE, context_reason
    return ComparisonResult(
        before.context,
        after.context,
        overall,
        overall_reason,
        freeze_columns(columns),
        resolution,
    )
