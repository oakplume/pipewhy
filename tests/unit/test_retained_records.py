from array import array
from dataclasses import replace

import pytest

from pipewhy.fingerprint.records import Mode
from pipewhy.lineage import (
    CheckStatus,
    RetainedReason,
    RetainedRecords,
    check_retained_records,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import SnapshotMetadata


def _details(
    context, *, records=None, metadata=None, artifact_id=1, observation_id=100
):
    records = [encode_record([(0, 42)])] if records is None else records
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    metadata = metadata or SnapshotMetadata(
        context.snapshot_id,
        context.source_namespace,
        context.source_version,
        "captured-fixture",
        context.scope,
        1000,
        2000,
        context.fingerprint,
        "value",
        "COMPLETE",
        len(records),
        len(records),
    )
    return RetainedRecords(
        metadata,
        artifact_id,
        observation_id,
        RecordBatch(metadata.context.profile_id, pool, offsets, lengths),
    )


@pytest.mark.parametrize("mode", list(Mode))
def test_retained_rows_match_snapshot_identity_and_captured_fingerprint(
    observations, comparison_context, mode
):
    context = replace(
        comparison_context,
        fingerprint=replace(comparison_context.fingerprint, mode=mode),
    )
    rows = observations([{"id": 1, "start": 31}], context=context)
    details = _details(context)
    result = check_retained_records(details, rows, 1)
    assert result.status is CheckStatus.PASS and result.reason is RetainedReason.MATCH
    assert result.context is context and result.metadata is details.metadata
    assert result.artifact_id == 1 and result.observation_id == 100
    assert result.records is not None
    pool, offsets, lengths = result.records
    assert pool.tolist() == [1, 2, 1, 0, 4, 1, 42]
    assert offsets.tolist() == [0] and lengths.tolist() == [7]
    assert all(view.readonly for view in result.records)
    with pytest.raises(TypeError):
        pool[0] = 99
    with pytest.raises(AttributeError):
        setattr(details, "artifact_id", 2)


@pytest.mark.parametrize("mode", list(Mode))
def test_complete_empty_retained_dataset_preserves_zero_record_identity(
    observations, comparison_context, mode
):
    context = replace(
        comparison_context,
        fingerprint=replace(comparison_context.fingerprint, mode=mode),
    )
    result = check_retained_records(
        _details(context, records=[]),
        observations([{"id": 1, "empty": True, "start": NULL_ID}], context=context),
        1,
    )
    assert result.status is CheckStatus.PASS
    assert result.records is not None
    assert [view.tolist() for view in result.records] == [[], [], []]


def test_wrong_count_at_ordered_end_is_mismatch_without_overflow(
    observations, comparison_context
):
    context = replace(
        comparison_context,
        fingerprint=replace(comparison_context.fingerprint, mode=Mode.ORDERED),
    )
    result = check_retained_records(
        _details(context),
        observations([{"id": 1, "empty": True, "start": NULL_ID}], context=context),
        1,
    )
    assert result.status is CheckStatus.INCOMPARABLE
    assert result.reason is RetainedReason.FINGERPRINT_MISMATCH


def test_oversized_length_vector_is_bounded_before_frame_alignment(
    observations, comparison_context
):
    details = _details(comparison_context)
    oversized = replace(
        details, records=details.records._replace(lengths=array("Q", [7, 7]))
    )
    with pytest.raises(ValueError, match="configured batch limits"):
        check_retained_records(oversized, observations([{"id": 1}]), 1, record_limit=1)


def test_absent_detail_does_not_attempt_a_live_read(observations):
    result = check_retained_records(None, observations([{"id": 1}]), 1)
    assert (
        result.status is CheckStatus.UNKNOWN
        and result.reason is RetainedReason.UNAVAILABLE
    )
    assert result.records is None and result.metadata is None


@pytest.mark.parametrize("resolution", ["dataset", "record"])
def test_newly_supplied_words_cannot_fabricate_finer_historical_retention(
    observations, comparison_context, resolution
):
    details = _details(comparison_context)
    coarse = replace(details, metadata=replace(details.metadata, resolution=resolution))
    result = check_retained_records(coarse, observations([{"id": 1}]), 1)
    assert (
        result.status is CheckStatus.UNKNOWN
        and result.reason is RetainedReason.UNAVAILABLE
    )
    assert result.records is None


@pytest.mark.parametrize(
    "changes",
    [
        {"snapshot_id": "b" * 32},
        {"source_namespace": "other"},
        {"source_version": "other"},
        {"scope": "other"},
    ],
)
def test_other_snapshot_namespace_version_or_scope_cannot_supply_historical_detail(
    observations, comparison_context, changes
):
    details = _details(comparison_context)
    result = check_retained_records(
        replace(details, metadata=replace(details.metadata, **changes)),
        observations([{"id": 1}]),
        1,
    )
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is RetainedReason.CONTEXT_MISMATCH
    )
    assert result.records is None


@pytest.mark.parametrize("field,value", [("artifact_id", 2), ("observation_id", 101)])
def test_wrong_artifact_or_observation_links_are_not_rebound(
    observations, comparison_context, field, value
):
    result = check_retained_records(
        replace(_details(comparison_context), **{field: value}),
        observations([{"id": 1}]),
        1,
    )
    assert result.reason is RetainedReason.CONTEXT_MISMATCH
    assert result.status is CheckStatus.INCOMPARABLE


def test_different_schema_context_is_incomparable(observations, comparison_context):
    details = _details(comparison_context)
    changed = replace(
        details.metadata, context=replace(details.metadata.context, schema_id="f" * 64)
    )
    result = check_retained_records(
        replace(details, metadata=changed), observations([{"id": 1}]), 1
    )
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is RetainedReason.CONTEXT_MISMATCH
    )


@pytest.mark.parametrize(
    "status,complete,reason",
    [
        (0, 0, RetainedReason.OBSERVATION_UNAVAILABLE),
        (2, 0, RetainedReason.READ_ERROR),
        (1, 0, RetainedReason.PARTIAL_READ),
    ],
)
def test_missing_error_or_partial_capture_cannot_prove_retained_rows(
    observations, comparison_context, status, complete, reason
):
    data = observations([{"id": 1, "status": status, "complete": complete}])
    result = check_retained_records(_details(comparison_context), data, 1)
    assert result.status is CheckStatus.UNKNOWN and result.reason is reason
    assert result.records is None


def test_unrepresented_artifact_stays_unavailable(observations, comparison_context):
    result = check_retained_records(_details(comparison_context), observations([]), 1)
    assert result.status is CheckStatus.UNKNOWN
    assert result.reason is RetainedReason.OBSERVATION_UNAVAILABLE
    assert result.observation_id == NULL_ID


@pytest.mark.parametrize(
    "records", [[encode_record([(0, 43)])], [encode_record([(0, 42)])] * 2]
)
def test_detail_values_or_count_must_match_the_observed_c3_state(
    observations, comparison_context, records
):
    result = check_retained_records(
        _details(comparison_context, records=records), observations([{"id": 1}]), 1
    )
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is RetainedReason.FINGERPRINT_MISMATCH
    )
    assert result.records is None


def test_unsupported_policy_does_not_decode_opaque_records(
    observations, comparison_context
):
    context = replace(comparison_context, algorithm_id="f" * 64)
    result = check_retained_records(
        _details(context), observations([{"id": 1, "wire": [99]}], context=context), 1
    )
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is RetainedReason.UNSUPPORTED_POLICY
    )


@pytest.mark.parametrize("limits", [{"word_limit": 6}, {"record_limit": 1}])
def test_configured_limits_bound_pool_and_record_views(
    observations, comparison_context, limits
):
    records = [encode_record([(0, 42)])] * 2 if "record_limit" in limits else None
    with pytest.raises(ValueError, match="configured batch limits"):
        check_retained_records(
            _details(comparison_context, records=records),
            observations([{"id": 1}]),
            1,
            **limits,
        )


def test_malformed_record_wire_is_an_explicit_error(observations, comparison_context):
    details = _details(comparison_context)
    bad = replace(
        details,
        records=RecordBatch(
            details.records.profile_id,
            array("Q", [99]),
            array("Q", [0]),
            array("Q", [1]),
        ),
    )
    with pytest.raises(ValueError, match="header"):
        check_retained_records(bad, observations([{"id": 1}]), 1)


@pytest.mark.parametrize(
    "field,value",
    [
        ("artifact_id", NULL_ID),
        ("observation_id", True),
        ("metadata", None),
        ("records", None),
    ],
)
def test_invalid_retained_metadata_cannot_construct_a_binding(
    comparison_context, field, value
):
    details = _details(comparison_context)
    with pytest.raises((ValueError, TypeError)):
        replace(details, **{field: value})


def test_batch_and_snapshot_profile_must_match(comparison_context):
    details = _details(comparison_context)
    with pytest.raises(ValueError, match="profiles are incompatible"):
        replace(details, records=details.records._replace(profile_id="e" * 64))


@pytest.mark.parametrize("invalid", [None, "view"])
def test_invalid_observation_views_fail(invalid):
    with pytest.raises(TypeError, match="validated ArtifactObservations"):
        check_retained_records(None, invalid, 1)


@pytest.mark.parametrize("invalid", [{}, "records"])
def test_invalid_detail_objects_fail(observations, invalid):
    with pytest.raises(TypeError, match="RetainedRecords or None"):
        check_retained_records(invalid, observations([]), 1)


@pytest.mark.parametrize("invalid", [True, -1, NULL_ID, "1"])
def test_invalid_detail_selections_fail(observations, invalid):
    with pytest.raises(ValueError, match="non-sentinel uint64"):
        check_retained_records(None, observations([]), invalid)


@pytest.mark.parametrize("limits", [{"record_limit": 0}, {"word_limit": True}])
def test_bad_limits_fail_even_when_no_history_is_supplied(observations, limits):
    with pytest.raises(ValueError, match="positive integer"):
        check_retained_records(None, observations([]), 1, **limits)
