from array import array
from dataclasses import replace

import pytest

from pipewhy.compare.classify import classify
from pipewhy.compare.context import Reason
from pipewhy.compare.hierarchy import aggregate_hierarchy, compare
from pipewhy.compare.results import Flags, Status
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.tables import NULL_ID


@pytest.mark.parametrize(
    "child,status,reason",
    [
        ({"id": 1, "parent": 0}, Status.SAME, Reason.CONTAINER_SAME),
        ({"id": 1, "parent": 0, "value": 43}, Status.CHANGED, Reason.CHILD_CHANGED),
        ({"id": 1, "parent": 0, "status": 2}, Status.UNKNOWN, Reason.CHILD_UNKNOWN),
    ],
)
def test_structural_parents_derive_child_facts_without_inventing_observations(
    observations, after_context, child, status, reason
):
    before = observations([{"id": 0, "level": 0}, {"id": 1, "parent": 0}])
    after = observations([{"id": 0, "level": 0}, child], context=after_context)
    result = compare(before, after)
    assert result.columns["status"][0] == status
    assert result.columns["reason"][0] == reason
    assert result.columns["before_observation_id"][0] == NULL_ID
    assert result.columns["after_observation_id"][0] == NULL_ID
    assert result.overall is status


def test_change_unknown_and_incomparability_survive_as_independent_subtree_evidence(
    observations, comparison_context, after_context
):
    fingerprint = FingerprintContext(
        comparison_context.fingerprint.schema_id, mode=Mode.ORDERED
    )
    before = observations(
        [
            {"id": 0, "level": 0},
            {"id": 1, "parent": 0},
            {"id": 2, "parent": 0},
            {"id": 3, "parent": 0},
        ],
        context=replace(comparison_context, fingerprint=fingerprint),
    )
    after = observations(
        [
            {"id": 0, "level": 0},
            {"id": 1, "parent": 0, "value": 43},
            {"id": 2, "parent": 0, "status": 2},
            {"id": 3, "parent": 0, "start": 7},
        ],
        context=replace(after_context, fingerprint=fingerprint),
    )
    result = compare(before, after)
    assert result.columns["status"][0] == Status.CHANGED
    flags = Flags(result.columns["flags"][0])
    assert flags & Flags.SUBTREE_CHANGED
    assert flags & Flags.SUBTREE_UNKNOWN
    assert flags & Flags.SUBTREE_INCOMPARABLE
    assert not flags & Flags.BEFORE_CAPTURED
    assert not flags & Flags.AFTER_CAPTURED


def test_incomparability_dominates_unknown_when_no_known_change(
    observations, comparison_context, after_context
):
    fingerprint = FingerprintContext(
        comparison_context.fingerprint.schema_id, mode=Mode.ORDERED
    )
    rows = [{"id": 0, "level": 0}, {"id": 1, "parent": 0}, {"id": 2, "parent": 0}]
    before = observations(
        rows, context=replace(comparison_context, fingerprint=fingerprint)
    )
    after = observations(
        [
            rows[0],
            {"id": 1, "parent": 0, "start": 7},
            {"id": 2, "parent": 0, "status": 2},
        ],
        context=replace(after_context, fingerprint=fingerprint),
    )
    result = compare(before, after)
    assert result.columns["status"][0] == Status.INCOMPARABLE
    assert result.columns["reason"][0] == Reason.CHILD_INCOMPARABLE
    assert result.columns["flags"][0] & Flags.SUBTREE_UNKNOWN


@pytest.mark.parametrize("added", [True, False])
def test_added_removed_parents_keep_presence_facts_and_child_uncertainty(
    observations, after_context, added
):
    present = [{"id": 0, "level": 0}, {"id": 1, "parent": 0, "status": 2}]
    result = compare(
        observations([] if added else present),
        observations(present if added else [], context=after_context),
    )
    assert (
        result.columns["status"].tolist()
        == [Status.ADDED if added else Status.REMOVED] * 2
    )
    assert result.columns["flags"][0] & Flags.SUBTREE_UNKNOWN
    assert result.columns["flags"][0] & Flags.SUBTREE_CHANGED


def test_data_parent_missing_capture_is_not_hidden_by_equal_children(
    observations, comparison_context, after_context
):
    rows = [{"id": 1, "status": 0}, {"id": 10, "parent": 1, "level": 2}]
    result = compare(
        observations(rows, context=replace(comparison_context, resolution="record")),
        observations(rows, context=replace(after_context, resolution="record")),
        resolution="record",
    )
    assert result.columns["status"].tolist() == [Status.UNKNOWN, Status.SAME]


def test_coarse_comparison_does_not_invent_fine_history(observations, after_context):
    before = observations([{"id": 1}])
    after = observations(
        [{"id": 1}, {"id": 10, "parent": 1, "level": 2}],
        context=replace(after_context, resolution="record"),
    )
    coarse = compare(before, after)
    assert coarse.resolution == "dataset"
    assert coarse.columns["artifact_id"].tolist() == [1]
    assert coarse.overall is Status.SAME
    fine = compare(before, after, resolution="record")
    assert fine.overall is Status.UNKNOWN
    assert fine.reason is Reason.RESOLUTION_UNAVAILABLE
    assert fine.columns["artifact_id"].tolist() == []


@pytest.mark.parametrize("failure", ["discovery", "capture"])
def test_complete_empty_container_and_incomplete_scope_remain_distinct(
    observations, after_context, failure
):
    rows = [{"id": 0, "level": 0}]
    assert (
        compare(observations(rows), observations(rows, context=after_context)).overall
        is Status.SAME
    )
    changes = (
        {"discovery_complete": False}
        if failure == "discovery"
        else {"capture_failures": ("FAILED",)}
    )
    result = compare(
        observations(rows),
        observations(rows, context=replace(after_context, **changes)),
    )
    assert result.columns["status"].tolist() == [Status.UNKNOWN]
    assert result.columns["flags"][0] & Flags.SUBTREE_UNKNOWN


def test_data_parent_with_uncertain_finer_inventory_stays_unknown(
    observations, comparison_context, after_context
):
    before = observations(
        [{"id": 1}], context=replace(comparison_context, resolution="record")
    )
    for changes in ({"discovery_complete": False}, {"capture_failures": ("FAILED",)}):
        after = observations(
            [{"id": 1}], context=replace(after_context, resolution="record", **changes)
        )
        assert compare(before, after, resolution="record").columns[
            "status"
        ].tolist() == [Status.UNKNOWN]


def test_historical_external_parents_do_not_invent_union_cycles(
    observations, after_context
):
    result = compare(
        observations([{"id": 1, "parent": 2}]),
        observations([{"id": 2, "parent": 1}], context=after_context),
    )
    assert result.columns["parent_id"].tolist() == [NULL_ID, NULL_ID]
    assert result.columns["before_parent_id"].tolist() == [2, NULL_ID]
    assert result.columns["after_parent_id"].tolist() == [NULL_ID, 1]
    assert result.columns["status"].tolist() == [Status.REMOVED, Status.ADDED]


def test_global_incompatibility_cannot_be_derived_as_empty_equality(
    observations, after_context
):
    result = compare(
        observations([]),
        observations([], context=replace(after_context, scope="other")),
    )
    assert result.overall is Status.INCOMPARABLE
    assert result.reason is Reason.SCOPE_MISMATCH


@pytest.mark.parametrize(
    "parents,message", [([2, 1], "cycle"), ([99, NULL_ID], "dangling parent")]
)
def test_malformed_result_hierarchies_fail_without_looping(
    observations, after_context, parents, message
):
    direct = classify(
        observations([{"id": 1}, {"id": 2}]),
        observations([{"id": 1}, {"id": 2}], context=after_context),
    )
    columns = dict(direct.columns)
    columns["parent_id"] = memoryview(array("Q", parents))
    with pytest.raises(ValueError, match=message):
        aggregate_hierarchy(direct._replace(columns=columns))


def test_node_level_changes_are_not_lost_by_coarse_projection(
    observations, after_context
):
    result = compare(
        observations([{"id": 1}]),
        observations(
            [{"id": 1, "level": 2}], context=replace(after_context, resolution="record")
        ),
    )
    assert result.columns["artifact_id"].tolist() == [1]
    assert result.columns["status"].tolist() == [Status.INCOMPARABLE]
    assert result.columns["reason"].tolist() == [Reason.LEVEL_CHANGED]


def test_deep_hierarchy_aggregation_uses_no_python_recursion(
    observations, after_context
):
    rows = [
        {"id": index, "level": 0, "parent": index - 1 if index else NULL_ID}
        for index in range(1100)
    ]
    rows.append({"id": 1100, "parent": 1099})
    changed = [*rows[:-1], {"id": 1100, "parent": 1099, "value": 43}]
    result = compare(observations(rows), observations(changed, context=after_context))
    assert len(result.columns["status"]) == 1101
    assert set(result.columns["status"]) == {Status.CHANGED}
    assert result.columns["reason"][0] == Reason.CHILD_CHANGED
