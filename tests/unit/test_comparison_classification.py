from dataclasses import replace
from decimal import Decimal
from hashlib import sha256

import pytest

from pipewhy.compare.classify import classify
from pipewhy.compare.context import Reason
from pipewhy.compare.results import Flags, Status
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile


@pytest.mark.parametrize(
    "before,after,status,reason",
    [
        ([{"id": 1}], [{"id": 1}], Status.SAME, Reason.NONE),
        ([{"id": 1}], [{"id": 1, "value": 43}], Status.CHANGED, Reason.VALUE_CHANGED),
        ([], [{"id": 1}], Status.ADDED, Reason.PRESENCE_ADDED),
        ([{"id": 1}], [], Status.REMOVED, Reason.PRESENCE_REMOVED),
        ([{"id": 1, "status": 2}], [{"id": 1}], Status.UNKNOWN, Reason.READ_ERROR),
        ([{"id": 1}], [{"id": 1, "status": 0}], Status.UNKNOWN, Reason.NOT_CAPTURED),
        ([{"id": 1, "complete": 0}], [{"id": 1}], Status.UNKNOWN, Reason.PARTIAL_READ),
        ([{"id": 1}], [{"id": 1, "complete": 0}], Status.UNKNOWN, Reason.PARTIAL_READ),
        (
            [{"id": 1, "empty": True}],
            [{"id": 1, "empty": True}],
            Status.SAME,
            Reason.NONE,
        ),
        ([{"id": 1, "empty": True}], [{"id": 1}], Status.CHANGED, Reason.VALUE_CHANGED),
        (
            [{"id": 1, "parent": 0, "status": 2}],
            [{"id": 1, "parent": 9}],
            Status.CHANGED,
            Reason.PARENT_CHANGED,
        ),
        (
            [{"id": 0, "level": 0}],
            [{"id": 0, "level": 0}],
            Status.UNKNOWN,
            Reason.NOT_CAPTURED,
        ),
    ],
)
def test_direct_truth_table_has_independent_expected_states(
    observations, after_context, before, after, status, reason
):
    result = classify(observations(before), observations(after, context=after_context))
    assert result.columns["artifact_id"].tolist() == sorted(
        {row["id"] for row in before + after}
    )
    assert result.columns["status"].tolist() == [status]
    assert result.columns["reason"].tolist() == [reason]
    if status in (Status.CHANGED, Status.ADDED, Status.REMOVED):
        assert result.overall is Status.CHANGED
    else:
        assert result.overall is status


@pytest.mark.parametrize(
    "before_complete,after_complete", [(False, True), (True, False), (False, False)]
)
@pytest.mark.parametrize("before,after", [([], [{"id": 1}]), ([{"id": 1}], [])])
def test_incomplete_discovery_never_proves_addition_or_removal(
    observations,
    comparison_context,
    after_context,
    before_complete,
    after_complete,
    before,
    after,
):
    result = classify(
        observations(
            before,
            context=replace(comparison_context, discovery_complete=before_complete),
        ),
        observations(
            after, context=replace(after_context, discovery_complete=after_complete)
        ),
    )
    assert result.columns["status"].tolist() == [Status.UNKNOWN]
    assert result.columns["reason"].tolist() == [Reason.DISCOVERY_INCOMPLETE]
    assert result.overall is Status.UNKNOWN


@pytest.mark.parametrize(
    "kind,reason",
    [
        ("namespace", Reason.NAMESPACE_MISMATCH),
        ("scope", Reason.SCOPE_MISMATCH),
        ("algorithm", Reason.ALGORITHM_UNSUPPORTED),
        ("profile", Reason.PROFILE_MISMATCH),
        ("unknown_profile", Reason.PROFILE_UNSUPPORTED),
        ("schema", Reason.SCHEMA_MISMATCH),
        ("mode", Reason.MODE_MISMATCH),
    ],
)
def test_ineligible_contexts_produce_incomparable_not_changes(
    observations, after_context, kind, reason
):
    changes = {
        "namespace": {"source_namespace": "other"},
        "scope": {"scope": "other"},
        "algorithm": {"algorithm_id": "0" * 64},
        "profile": {
            "fingerprint": FingerprintContext(
                after_context.fingerprint.schema_id, Profile.LOGICAL.identity
            )
        },
        "unknown_profile": {
            "fingerprint": FingerprintContext(
                after_context.fingerprint.schema_id, "0" * 64
            )
        },
        "schema": {"fingerprint": FingerprintContext("0" * 64)},
        "mode": {
            "fingerprint": FingerprintContext(
                after_context.fingerprint.schema_id, mode=Mode.ORDERED
            )
        },
    }
    context = replace(after_context, **changes[kind])
    result = classify(
        observations([{"id": 1}]), observations([{"id": 1}], context=context)
    )
    assert result.overall is Status.INCOMPARABLE
    assert result.reason is reason
    assert result.columns["status"].tolist() == (
        [] if kind in ("namespace", "scope") else [Status.INCOMPARABLE]
    )
    assert result.columns["reason"].tolist() == (
        [] if kind in ("namespace", "scope") else [reason]
    )


def test_ordered_offset_and_node_level_changes_remain_incomparable(
    observations, comparison_context, after_context
):
    ordered = FingerprintContext(
        comparison_context.fingerprint.schema_id, mode=Mode.ORDERED
    )
    before = observations(
        [{"id": 1}], context=replace(comparison_context, fingerprint=ordered)
    )
    after = observations(
        [{"id": 1, "start": 7}], context=replace(after_context, fingerprint=ordered)
    )
    assert classify(before, after).columns["reason"].tolist() == [
        Reason.ORDERED_OFFSET_MISMATCH
    ]
    before = observations([{"id": 1}])
    after = observations(
        [{"id": 1, "level": 2}], context=replace(after_context, resolution="record")
    )
    result = classify(before, after)
    assert result.columns["status"].tolist() == [Status.INCOMPARABLE]
    assert result.columns["reason"].tolist() == [Reason.LEVEL_CHANGED]
    assert result.columns["flags"][0] & Flags.LEVEL_CHANGED


def test_finer_unretained_nodes_do_not_masquerade_as_additions(
    observations, after_context
):
    result = classify(
        observations([]),
        observations(
            [{"id": 10, "level": 2}],
            context=replace(after_context, resolution="record"),
        ),
    )
    assert result.columns["status"].tolist() == [Status.UNKNOWN]
    assert result.columns["reason"].tolist() == [Reason.RESOLUTION_UNAVAILABLE]


def test_state_evidence_retains_indices_ids_times_and_independent_uncertainty(
    observations, after_context
):
    before = observations([{"id": 7}, {"id": 1, "parent": 99, "status": 2}])
    after = observations([{"id": 1, "parent": 88}, {"id": 7}], context=after_context)
    result = classify(before, after)
    assert result.schema_version == "1.0"
    assert result.before == before.context
    assert result.after == after.context
    assert result.columns["artifact_id"].tolist() == [1, 7]
    assert result.columns["before_index"].tolist() == [1, 0]
    assert result.columns["after_index"].tolist() == [0, 1]
    assert result.columns["before_observation_id"].tolist() == [101, 100]
    assert result.columns["after_observation_id"].tolist() == [100, 101]
    assert result.columns["before_observed_at_ns"].tolist() == [1001, 1000]
    assert result.columns["after_observed_at_ns"].tolist() == [1000, 1001]
    assert result.columns["before_parent_id"].tolist() == [99, NULL_ID]
    assert result.columns["after_parent_id"].tolist() == [88, NULL_ID]
    assert result.columns["parent_id"].tolist() == [NULL_ID, NULL_ID]
    flags = Flags(result.columns["flags"][0])
    assert flags & Flags.PARENT_CHANGED
    assert flags & Flags.SUBTREE_UNKNOWN
    assert flags & Flags.SUBTREE_CHANGED
    assert flags & Flags.BEFORE_PARENT_OUTSIDE_SCOPE
    assert flags & Flags.AFTER_PARENT_OUTSIDE_SCOPE
    assert all(buffer.readonly for buffer in result.columns.values())
    assert not hasattr(result.columns, "__setitem__")
    with pytest.raises(TypeError):
        result.columns["status"][0] = 99


def test_complete_empty_inventory_and_unknown_empty_inventory_are_distinct(
    observations, after_context
):
    assert (
        classify(observations([]), observations([], context=after_context)).overall
        is Status.SAME
    )
    partial = observations([], context=replace(after_context, discovery_complete=False))
    result = classify(observations([]), partial)
    assert result.overall is Status.UNKNOWN
    assert result.reason is Reason.DISCOVERY_INCOMPLETE


def test_container_incomplete_discovery_stays_unknown(observations, after_context):
    result = classify(
        observations([{"id": 0, "level": 0}]),
        observations(
            [{"id": 0, "level": 0}],
            context=replace(after_context, discovery_complete=False),
        ),
    )
    assert result.columns["status"].tolist() == [Status.UNKNOWN]
    assert result.columns["reason"].tolist() == [Reason.DISCOVERY_INCOMPLETE]


def test_scope_capture_failures_cannot_become_an_overall_same(
    observations, after_context
):
    incomplete = replace(
        after_context, capture_failures=("READ_FAILED: omitted observation",)
    )
    result = classify(
        observations([{"id": 1}]), observations([{"id": 1}], context=incomplete)
    )
    assert result.columns["status"].tolist() == [Status.SAME]
    assert result.overall is Status.UNKNOWN
    assert result.reason is Reason.CAPTURE_INCOMPLETE
    assert result.after.capture_failures == ("READ_FAILED: omitted observation",)


@pytest.mark.parametrize(
    "profile,expected",
    [(Profile.STRICT, Status.CHANGED), (Profile.LOGICAL, Status.SAME)],
)
def test_logical_equivalence_remains_opt_in(
    observations, comparison_context, after_context, profile, expected
):
    context = FingerprintContext(
        sha256(b"field 0 decimal").hexdigest(), profile.identity
    )
    before = observations(
        [{"id": 1, "value": Decimal("1.00")}],
        context=replace(comparison_context, fingerprint=context),
    )
    after = observations(
        [{"id": 1, "value": Decimal("1.0")}],
        context=replace(after_context, fingerprint=context),
    )
    assert classify(before, after).columns["status"].tolist() == [expected]
