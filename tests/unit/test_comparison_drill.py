from dataclasses import replace

import pytest

from pipewhy.compare import Availability, Flags, Reason, Status, compare, drill_down
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile


def test_drill_selects_only_retained_descendants_at_requested_level(
    observations, comparison_context, after_context
):
    rows = [
        {"id": 0, "level": 0},
        {"id": 1, "parent": 0},
        {"id": 10, "parent": 1, "level": 2},
        {"id": 11, "parent": 1, "level": 2},
        {"id": 2, "parent": 0},
        {"id": 20, "parent": 2, "level": 2},
    ]
    changed = [dict(row, value=43) if row["id"] == 11 else row for row in rows]
    before = observations(
        rows, context=replace(comparison_context, resolution="record")
    )
    after = observations(changed, context=replace(after_context, resolution="record"))
    result = drill_down(before, after, 1, resolution="record")
    assert result.status is Availability.AVAILABLE
    assert result.reason is Reason.NONE
    assert result.before == before.context
    assert result.after == after.context
    assert result.artifact_id == 1
    assert result.resolution == "record"
    detail = result.comparison
    assert detail is not None
    assert detail.columns["artifact_id"].tolist() == [10, 11]
    assert detail.columns["status"].tolist() == [Status.SAME, Status.CHANGED]
    assert detail.columns["parent_id"].tolist() == [NULL_ID, NULL_ID]
    assert detail.columns["before_parent_id"].tolist() == [1, 1]


@pytest.mark.parametrize("limited_side", ["before", "after"])
def test_finer_current_data_does_not_substitute_for_unretained_history(
    observations, comparison_context, after_context, limited_side
):
    coarse = [{"id": 1}]
    fine = [{"id": 1}, {"id": 10, "parent": 1, "level": 2}]
    before = observations(
        coarse if limited_side == "before" else fine,
        context=replace(
            comparison_context,
            resolution="dataset" if limited_side == "before" else "record",
        ),
    )
    after = observations(
        coarse if limited_side == "after" else fine,
        context=replace(
            after_context, resolution="dataset" if limited_side == "after" else "record"
        ),
    )
    result = drill_down(before, after, 1, resolution="record")
    assert result.status is Availability.UNAVAILABLE
    assert result.reason is Reason.RESOLUTION_UNAVAILABLE
    assert result.comparison is None
    assert compare(before, after).overall is Status.SAME


def test_unknown_selection_is_unavailable_not_an_empty_success(
    observations, after_context
):
    result = drill_down(
        observations([{"id": 1}]),
        observations([{"id": 1}], context=after_context),
        99,
        resolution="dataset",
    )
    assert result.status is Availability.UNAVAILABLE
    assert result.reason is Reason.SELECTION_UNAVAILABLE
    assert result.comparison is None


@pytest.mark.parametrize("failure", ["discovery", "capture"])
def test_incomplete_empty_detail_is_unavailable_but_complete_empty_is_known(
    observations, comparison_context, after_context, failure
):
    rows = [{"id": 1, "empty": True}]
    before = observations(
        rows, context=replace(comparison_context, resolution="record")
    )
    complete_context = replace(after_context, resolution="record")
    complete = drill_down(
        before, observations(rows, context=complete_context), 1, resolution="record"
    )
    assert complete.status is Availability.AVAILABLE
    assert complete.comparison is not None
    assert complete.comparison.columns["artifact_id"].tolist() == []
    changes = (
        {"discovery_complete": False}
        if failure == "discovery"
        else {"capture_failures": ("FAILED",)}
    )
    unavailable = drill_down(
        before,
        observations(rows, context=replace(complete_context, **changes)),
        1,
        resolution="record",
    )
    assert unavailable.status is Availability.UNAVAILABLE
    assert unavailable.reason is Reason.SELECTION_UNAVAILABLE


def test_available_partial_detail_retains_unknown_scope_evidence(
    observations, comparison_context, after_context
):
    rows = [{"id": 1}, {"id": 10, "parent": 1, "level": 2}]
    before = observations(
        rows, context=replace(comparison_context, resolution="record")
    )
    after = observations(
        rows,
        context=replace(after_context, resolution="record", discovery_complete=False),
    )
    result = drill_down(before, after, 1, resolution="record")
    assert result.status is Availability.AVAILABLE
    assert result.comparison is not None
    assert result.comparison.columns["status"].tolist() == [Status.SAME]
    assert result.comparison.overall is Status.UNKNOWN
    assert not result.after.discovery_complete


def test_retrievable_incompatible_detail_stays_incomparable(
    observations, comparison_context, after_context
):
    rows = [{"id": 1}, {"id": 10, "parent": 1, "level": 2}]
    before = observations(
        rows, context=replace(comparison_context, resolution="record")
    )
    other = FingerprintContext(
        after_context.fingerprint.schema_id, Profile.LOGICAL.identity
    )
    after = observations(
        rows, context=replace(after_context, resolution="record", fingerprint=other)
    )
    result = drill_down(before, after, 1, resolution="record")
    assert result.status is Availability.AVAILABLE
    assert result.comparison is not None
    assert result.comparison.columns["status"].tolist() == [Status.INCOMPARABLE]
    assert result.comparison.reason is Reason.PROFILE_MISMATCH


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"source_namespace": "other"}, Reason.NAMESPACE_MISMATCH),
        ({"scope": "other"}, Reason.SCOPE_MISMATCH),
    ],
)
def test_different_identity_domains_are_not_drilled_as_matching_nodes(
    observations, after_context, changes, reason
):
    result = drill_down(
        observations([{"id": 1}]),
        observations([{"id": 1}], context=replace(after_context, **changes)),
        1,
        resolution="dataset",
    )
    assert result.status is Availability.UNAVAILABLE
    assert result.reason is reason


def test_level_change_boundary_evidence_survives_drill_selection(
    observations, comparison_context, after_context
):
    before = observations(
        [{"id": 1, "level": 2}], context=replace(comparison_context, resolution="value")
    )
    after = observations(
        [{"id": 1, "level": 3}], context=replace(after_context, resolution="value")
    )
    result = drill_down(before, after, 1, resolution="record")
    assert result.status is Availability.AVAILABLE
    assert result.comparison is not None
    assert result.comparison.columns["status"].tolist() == [Status.INCOMPARABLE]
    assert result.comparison.columns["flags"][0] & Flags.LEVEL_CHANGED


@pytest.mark.parametrize("invalid", [-1, True, NULL_ID, "1"])
def test_invalid_drill_ids_and_unknown_resolutions_fail(
    observations, after_context, invalid
):
    before, after = observations([]), observations([], context=after_context)
    with pytest.raises(ValueError, match="non-sentinel uint64"):
        drill_down(before, after, invalid, resolution="dataset")
    with pytest.raises(ValueError, match="requested comparison resolution"):
        drill_down(before, after, 1, resolution="future")
