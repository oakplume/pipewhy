from array import array
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.compare import ArtifactObservations, Reason, Status
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.lineage import (
    CheckReason,
    CheckStatus,
    Evidence,
    EvidenceKind,
    RetainedReason,
    RetainedRecords,
    RowReason,
    TransformRule,
    check_transform,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import EncodedRecord, encode_record
from pipewhy.normalize.scalars import MISSING
from pipewhy.snapshots import SnapshotMetadata


def _records(rows, profile=Profile.STRICT):
    return [
        encode_record([(0, key), (1, amount)], profile=profile) for key, amount in rows
    ]


def _batch(records, profile):
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    return RecordBatch(profile, pool, offsets, lengths)


@pytest.fixture
def transform_inputs(observations, comparison_context, lineage_graph):
    def build(
        source_records=None,
        target_records=None,
        *,
        profile=Profile.STRICT,
        mode=Mode.MULTISET,
        source_start=0,
        target_start=0,
    ):
        source_records = (
            _records([(0, 100), (1, 250)], profile)
            if source_records is None
            else source_records
        )
        target_records = (
            _records([(0, Decimal("1.00")), (1, Decimal("2.50"))], profile)
            if target_records is None
            else target_records
        )
        types = {(0, 3), (0, 4), (1, 3), (1, 4), (1, 8)}
        for record in (*source_records, *target_records):
            cursor = 3
            for _ in range(record.words[2]):
                identifier, kind, length = record.words[cursor : cursor + 3]
                types.add((identifier, kind))
                cursor += 3 + length
        schema = sha256(
            json.dumps({"fields": sorted(types), "exclusions": []}).encode()
        ).hexdigest()
        context = replace(
            comparison_context,
            fingerprint=FingerprintContext(schema, profile.identity, mode),
        )
        before, after = fingerprint(
            source_records, context.fingerprint, start=source_start
        ), fingerprint(target_records, context.fingerprint, start=target_start)
        data = observations(
            [{"id": 1, "wire": before.words}, {"id": 2, "wire": after.words}],
            context=context,
        )
        graph = lineage_graph([1, 2], [(0, 1, 2, 1, 0, 0)])
        count = len(source_records) + len(target_records)
        metadata = SnapshotMetadata(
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
            count,
            count,
        )
        options = {
            "rule": TransformRule(0, graph.context.source_version),
            "source": RetainedRecords(
                metadata, 1, 100, _batch(source_records, profile.identity)
            ),
            "target": RetainedRecords(
                metadata, 2, 101, _batch(target_records, profile.identity)
            ),
            "evidence": Evidence(
                0,
                EvidenceKind.DECLARED,
                "fixture-adapter",
                graph.context.source_version,
                True,
            ),
        }
        return graph, data, options

    return build


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_valid_transform_passes_despite_different_typed_fingerprints(
    transform_inputs, profile, mode
):
    graph, data, options = transform_inputs(profile=profile, mode=mode)
    result = check_transform(graph, data, 0, **options)
    assert (
        result.check.status is CheckStatus.PASS
        and result.check.reason is CheckReason.MATCH
    )
    assert result.check.content_status is Status.CHANGED
    assert result.check.content_reason is Reason.VALUE_CHANGED
    assert result.check.transform_id == 0 and result.rule is options["rule"]
    assert result.source is not None and result.source.status is CheckStatus.PASS
    assert result.target is not None and result.target.status is CheckStatus.PASS
    assert {name: values.tolist() for name, values in result.rows.items()} == {
        "source_index": [0, 1],
        "target_index": [0, 1],
        "status": [0, 0],
        "reason": [0, 0],
    }
    assert all(
        values.readonly and type(values.obj) is bytes for values in result.rows.values()
    )
    schema = json.loads(
        (Path(__file__).parents[1] / "fixtures" / "lineage_schema_v1.json").read_text()
    )
    assert {name: values.format for name, values in result.rows.items()} == schema[
        "column_dtypes"
    ]["transform_rows"]


def test_reordering_and_different_ordered_starts_use_complete_row_keys(
    transform_inputs,
):
    target = _records([(1, Decimal("2.50")), (0, Decimal("1.00"))])
    graph, data, options = transform_inputs(
        target_records=target, mode=Mode.ORDERED, source_start=17, target_start=31
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.PASS
    assert result.check.content_status is Status.INCOMPARABLE
    assert result.check.content_reason is Reason.ORDERED_OFFSET_MISMATCH
    assert result.rows["source_index"].tolist() == [0, 1]
    assert result.rows["target_index"].tolist() == [1, 0]


def test_physical_word_pool_order_does_not_replace_logical_record_offsets(
    transform_inputs,
):
    graph, data, options = transform_inputs()
    source = options["source"]
    record_a, record_b = _records([(0, 100), (1, 250)])
    words = record_b.words + record_a.words
    options["source"] = replace(
        source,
        records=RecordBatch(
            source.records.profile_id,
            words,
            array("Q", [len(record_b.words), 0]),
            array("Q", [len(record_a.words), len(record_b.words)]),
        ),
    )
    assert check_transform(graph, data, 0, **options).check.status is CheckStatus.PASS


def test_one_cent_mutation_fails_only_its_matched_row(transform_inputs):
    graph, data, options = transform_inputs(
        source_records=_records([(0, 100), (1, 251)])
    )
    result = check_transform(graph, data, 0, **options)
    assert (
        result.check.status is CheckStatus.FAIL
        and result.check.reason is CheckReason.DIFFERENT
    )
    assert result.rows["status"].tolist() == [CheckStatus.PASS, CheckStatus.FAIL]
    assert result.rows["reason"].tolist() == [RowReason.MATCH, RowReason.DIFFERENT]


@pytest.mark.parametrize(
    "source,target,reason",
    [
        ([], [(0, Decimal("1.00"))], RowReason.MISSING_SOURCE),
        ([(0, 100)], [], RowReason.MISSING_TARGET),
        ([(0, 100), (1, 250)], [(0, Decimal("1.00"))], RowReason.MISSING_TARGET),
        (
            [(0, 100)],
            [(0, Decimal("1.00")), (1, Decimal("2.50"))],
            RowReason.MISSING_SOURCE,
        ),
    ],
)
def test_complete_key_or_count_differences_are_explicit_failures(
    transform_inputs, source, target, reason
):
    graph, data, options = transform_inputs(_records(source), _records(target))
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.FAIL
    assert reason in result.rows["reason"]


def test_complete_empty_inputs_have_the_declared_empty_identity(transform_inputs):
    graph, data, options = transform_inputs([], [])
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.PASS
    assert {name: values.tolist() for name, values in result.rows.items()} == {
        "source_index": [],
        "target_index": [],
        "status": [],
        "reason": [],
    }


@pytest.mark.parametrize(
    "source,target",
    [
        ([(0, 100), (0, 100)], [(0, Decimal("1.00"))]),
        ([(0, 100)], [(0, Decimal("1.00")), (0, Decimal("1.00"))]),
        ([(0, 100), (0, 100)], [(0, Decimal("1.00")), (0, Decimal("1.00"))]),
    ],
)
def test_duplicate_keys_are_not_arbitrarily_paired(transform_inputs, source, target):
    graph, data, options = transform_inputs(_records(source), _records(target))
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.FAIL
    assert set(result.rows["reason"]) == {RowReason.DUPLICATE_KEY}
    assert len(result.rows["status"]) == len(source) + len(target)
    assert all(
        source == NULL_ID or target == NULL_ID
        for source, target in zip(
            result.rows["source_index"], result.rows["target_index"]
        )
    )


@pytest.mark.parametrize("side", ["source", "target"])
@pytest.mark.parametrize(
    "key,status",
    [
        (MISSING, CheckStatus.UNKNOWN),
        (None, CheckStatus.UNKNOWN),
        (False, CheckStatus.INCOMPARABLE),
        (0.0, CheckStatus.INCOMPARABLE),
    ],
)
def test_unusable_keys_do_not_invent_a_missing_counterpart(
    transform_inputs, side, key, status
):
    source = _records([(key if side == "source" else 0, 100)])
    target = _records([(key if side == "target" else 0, Decimal("1.00"))])
    graph, data, options = transform_inputs(source, target)
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is status
    assert CheckStatus.FAIL not in result.rows["status"]
    assert RowReason.COUNTERPART_KEY_UNAVAILABLE in result.rows["reason"]


def test_absent_key_field_is_unknown_not_default_integer_zero(transform_inputs):
    graph, data, options = transform_inputs(
        [encode_record([(1, 100)])], _records([(0, Decimal("1.00"))])
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.UNKNOWN
    assert RowReason.KEY_UNAVAILABLE in result.rows["reason"]


def test_signed_and_full_unsigned_business_keys_do_not_collide_with_index_sentinels(
    transform_inputs,
):
    graph, data, options = transform_inputs(
        _records([(-1, -100), (NULL_ID, 250)]),
        _records([(NULL_ID, Decimal("2.50")), (-1, Decimal("-1.00"))]),
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.PASS
    assert result.rows["source_index"].tolist() == [0, 1]
    assert result.rows["target_index"].tolist() == [1, 0]


@pytest.mark.parametrize(
    "source,target,status,reason",
    [
        (MISSING, Decimal("1.00"), CheckStatus.UNKNOWN, RowReason.AMOUNT_UNAVAILABLE),
        (100, None, CheckStatus.UNKNOWN, RowReason.AMOUNT_UNAVAILABLE),
        (100, Decimal("NaN"), CheckStatus.UNKNOWN, RowReason.NONFINITE),
        (1.0, Decimal(".01"), CheckStatus.INCOMPARABLE, RowReason.AMOUNT_UNSUPPORTED),
    ],
)
def test_unavailable_and_unsupported_amounts_preserve_their_reasons(
    transform_inputs, source, target, status, reason
):
    graph, data, options = transform_inputs(
        _records([(0, source)]), _records([(0, target)])
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is status
    assert result.rows["reason"].tolist() == [reason]


def test_known_numeric_failure_retains_other_unknown_row_evidence(transform_inputs):
    graph, data, options = transform_inputs(
        _records([(0, 100), (MISSING, 250)]),
        _records([(0, Decimal("1.01")), (1, Decimal("2.50"))]),
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.FAIL
    assert CheckStatus.UNKNOWN in result.rows["status"]
    assert CheckStatus.FAIL in result.rows["status"]


@pytest.mark.parametrize("side", ["source", "target"])
def test_extra_selected_fields_are_not_silently_ignored(transform_inputs, side):
    source = (
        [encode_record([(0, 0), (1, 100), (2, "extra")])]
        if side == "source"
        else _records([(0, 100)])
    )
    target = (
        [encode_record([(0, 0), (1, Decimal("1.00")), (2, "extra")])]
        if side == "target"
        else _records([(0, Decimal("1.00"))])
    )
    graph, data, options = transform_inputs(source, target)
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert result.rows["reason"].tolist() == [RowReason.EXTRA_FIELDS]


@pytest.mark.parametrize("side", ["source", "target"])
def test_missing_retained_input_never_uses_a_current_read(transform_inputs, side):
    graph, data, options = transform_inputs()
    options[side] = None
    result = check_transform(graph, data, 0, **options)
    assert (
        result.check.status is CheckStatus.UNKNOWN
        and result.check.reason is CheckReason.DETAILS_UNAVAILABLE
    )
    assert len(result.rows["status"]) == 0


@pytest.mark.parametrize("side", ["source", "target"])
def test_coarse_capture_cannot_be_upgraded_by_newly_supplied_value_words(
    transform_inputs, side
):
    graph, data, options = transform_inputs()
    details = options[side]
    options[side] = replace(
        details, metadata=replace(details.metadata, resolution="dataset")
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.UNKNOWN
    assert getattr(result, side).reason is RetainedReason.UNAVAILABLE


def test_wrong_snapshot_or_fingerprint_details_are_incomparable(transform_inputs):
    graph, data, options = transform_inputs()
    source = options["source"]
    options["source"] = replace(
        source, metadata=replace(source.metadata, snapshot_id="b" * 32)
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert result.check.reason is CheckReason.DETAILS_INCOMPARABLE
    assert result.source is not None
    assert result.source.reason is RetainedReason.CONTEXT_MISMATCH


def test_wrong_value_payload_is_incomparable_instead_of_an_observed_rule_failure(
    transform_inputs,
):
    graph, data, options = transform_inputs()
    source = options["source"]
    options["source"] = replace(
        source,
        records=_batch(_records([(0, 100), (1, 251)]), source.records.profile_id),
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert (
        result.source is not None
        and result.source.reason is RetainedReason.FINGERPRINT_MISMATCH
    )
    assert len(result.rows["status"]) == 0


def test_partial_read_cannot_be_repaired_with_supplied_record_bytes(transform_inputs):
    graph, data, options = transform_inputs()
    columns = {
        name: array("B" if values.format == "B" else "Q", values)
        for name, values in data.columns.items()
    }
    columns["read_complete"][0] = 0
    partial = ArtifactObservations(data.context, columns)
    result = check_transform(graph, partial, 0, **options)
    assert result.check.status is CheckStatus.UNKNOWN
    assert result.check.content_reason is Reason.PARTIAL_READ
    assert (
        result.source is not None
        and result.source.reason is RetainedReason.PARTIAL_READ
    )


def test_incomplete_provenance_keeps_a_numeric_counterexample_visible(transform_inputs):
    graph, data, options = transform_inputs(
        source_records=_records([(0, 100), (1, 251)])
    )
    options["evidence"] = replace(
        options["evidence"], complete=False, diagnostics=("TRACE_PARTIAL",)
    )
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.UNKNOWN
    assert result.check.reason is CheckReason.EVIDENCE_INCOMPLETE
    assert CheckStatus.FAIL in result.rows["status"]


def test_extra_fields_with_unknown_key_retain_both_scope_limitations(transform_inputs):
    source = [encode_record([(0, MISSING), (1, 100), (2, "extra")])]
    graph, data, options = transform_inputs(source, _records([(0, Decimal("1.00"))]))
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert RowReason.EXTRA_FIELDS in result.rows["reason"]
    assert RowReason.COUNTERPART_KEY_UNAVAILABLE in result.rows["reason"]


@pytest.mark.parametrize("key", [MISSING, False])
def test_mixed_unusable_keys_preserve_incomparability_without_false_absence(
    transform_inputs, key
):
    source = _records([(key, 100), (False if key is MISSING else MISSING, 250)])
    graph, data, options = transform_inputs(source, _records([(0, Decimal("1.00"))]))
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert CheckStatus.FAIL not in result.rows["status"]


def test_malformed_absent_key_payload_is_not_accepted_as_unknown(transform_inputs):
    malformed = EncodedRecord(
        Profile.STRICT.identity, array("Q", [1, 2, 2, 0, 0, 1, 99, 1, 4, 1, 100])
    )
    graph, data, options = transform_inputs(
        [malformed], _records([(0, Decimal("1.00"))])
    )
    with pytest.raises(ValueError, match="Absent C2 keys"):
        check_transform(graph, data, 0, **options)


@pytest.mark.parametrize("missing", ["rule", "evidence"])
def test_missing_control_metadata_is_unknown_without_discarding_content_facts(
    transform_inputs, missing
):
    graph, data, options = transform_inputs()
    options[missing] = None
    result = check_transform(graph, data, 0, **options)
    assert result.check.status is CheckStatus.UNKNOWN
    assert result.check.reason is (
        CheckReason.TRANSFORM_UNAVAILABLE
        if missing == "rule"
        else CheckReason.EVIDENCE_UNAVAILABLE
    )
    assert result.check.content_status is Status.CHANGED


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"transform_id": 1}, CheckReason.TRANSFORM_MISMATCH),
        ({"source_version": "other"}, CheckReason.TRANSFORM_MISMATCH),
        ({"name": "other-v1"}, CheckReason.TRANSFORM_UNSUPPORTED),
        ({"integer_factor": 10}, CheckReason.TRANSFORM_UNSUPPORTED),
        ({"source_unit": "other"}, CheckReason.TRANSFORM_UNSUPPORTED),
        ({"target_unit": "other"}, CheckReason.TRANSFORM_UNSUPPORTED),
        ({"key_field_id": 2}, CheckReason.TRANSFORM_UNSUPPORTED),
    ],
)
def test_rule_identity_and_exact_supported_definition_are_enforced(
    transform_inputs, changes, reason
):
    graph, data, options = transform_inputs()
    options["rule"] = replace(options["rule"], **changes)
    result = check_transform(graph, data, 0, **options)
    assert (
        result.check.status is CheckStatus.INCOMPARABLE
        and result.check.reason is reason
    )


def test_namespace_mismatch_does_not_attempt_retained_id_matching(
    transform_inputs, lineage_graph
):
    graph, data, options = transform_inputs()
    other = lineage_graph(
        [1, 2],
        [(0, 1, 2, 1, 0, 0)],
        context=replace(graph.context, source_namespace="other"),
    )
    result = check_transform(other, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert result.check.content_reason is Reason.NAMESPACE_MISMATCH
    assert result.source is None and result.target is None


@pytest.mark.parametrize("relation", [0, 2])
def test_copy_and_derived_relations_are_not_forced_through_a_transform(
    transform_inputs, lineage_graph, relation
):
    graph, data, options = transform_inputs()
    other = lineage_graph(
        [1, 2], [(0, 1, 2, relation, 0, NULL_ID if relation == 0 else 0)]
    )
    result = check_transform(other, data, 0, **options)
    assert result.check.status is CheckStatus.INCOMPARABLE
    assert result.check.reason is CheckReason.RELATION_UNSUPPORTED


@pytest.mark.parametrize(
    "changes",
    [
        {"transform_id": NULL_ID},
        {"key_field_id": True},
        {"amount_field_id": -1},
        {"key_field_id": 1},
        {"source_version": ""},
        {"name": 1},
        {"source_unit": None},
        {"integer_factor": 0},
        {"integer_factor": True},
    ],
)
def test_malformed_transform_declarations_fail(changes):
    with pytest.raises(ValueError):
        replace(TransformRule(0, "declarations-v1"), **changes)


@pytest.mark.parametrize("option", ["rule", "source", "target"])
def test_wrong_api_metadata_types_fail(transform_inputs, option):
    graph, data, options = transform_inputs()
    options[option] = "invalid"
    with pytest.raises(TypeError):
        check_transform(graph, data, 0, **options)


@pytest.mark.parametrize(
    "limits",
    [
        {"record_limit": 0},
        {"word_limit": True},
        {"value_word_limit": 0},
        {"value_word_limit": True},
    ],
)
def test_bad_transform_limits_fail(transform_inputs, limits):
    graph, data, options = transform_inputs()
    with pytest.raises(ValueError, match="positive integer"):
        check_transform(graph, data, 0, **options, **limits)


def test_amount_payload_limits_are_checked_before_copying_selected_words(
    transform_inputs,
):
    graph, data, options = transform_inputs()
    with pytest.raises(ValueError, match="value_word_limit"):
        check_transform(graph, data, 0, **options, value_word_limit=6)
