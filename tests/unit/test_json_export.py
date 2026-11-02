from array import array
from dataclasses import replace
from enum import Enum
import json

import pytest

from pipewhy.compare import Status, compare
from pipewhy.export import (
    OUTPUT_SCHEMA_VERSION,
    json_fingerprint,
    json_receipt,
    json_result,
)
from pipewhy.fingerprint.records import (
    ALGORITHM,
    ALGORITHM_ID,
    FingerprintContext,
    Mode,
)
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, diff_query, snapshot_query
from pipewhy.snapshots import SnapshotMetadata


def test_all_six_families_keep_full_fields_typed_columns_and_page_qualifiers(
    consumer_queries,
):
    for page in (*consumer_queries.pages, consumer_queries.observations):
        text = json_result(page)
        document = json.loads(text)
        assert set(document) == {
            "format",
            "version",
            "query_schema_version",
            "family",
            "result",
        }
        assert document["format"] == "pipewhy.result"
        assert document["version"] == OUTPUT_SCHEMA_VERSION == "1.0"
        assert document["query_schema_version"] == page.schema_version == "1.0"
        assert document["family"] == page.family
        result = document["result"]
        assert set(result) >= set(page._fields)
        assert result["family"] == page.family and result["schema_version"] == "1.0"
        assert result["query_id"] == page.query_id
        assert result["total_count"] == str(page.total_count)
        assert result["returned_count"] == str(page.returned_count)
        assert result["truncated"] is True and result["next_cursor"] == page.next_cursor
        for name, values in page.columns.items():
            assert result["columns"][name] == (
                list(values) if values.format == "B" else list(map(str, values))
            )
        assert text.endswith("\n") and text.count("\n") == 1


def test_divergence_support_and_timing_are_not_simplified_into_a_cause(
    consumer_queries,
):
    page = consumer_queries.pages.incident
    result = json.loads(json_result(page))["result"]
    analysis = result["analysis"]
    assert result["analysis_availability"] == analysis["availability"] == "AVAILABLE"
    assert analysis["support_count"] == "1" and analysis["support_total_count"] == "2"
    assert analysis["supports_truncated"] is True
    item = analysis["items"][0]
    assert item["supports_truncated"] is True and item["support_total_count"] == "2"
    assert item["clock_domain"] is None and item["ranking_status"] == 3
    assert item["timing"]["time_valid"] == ["0"]
    assert item["checks"][0]["status"] == 2
    assert item["checks"][0]["evidence"]["kind"] == 0
    assert item["checks"][0]["evidence"]["complete"] is True
    assert item["checks"][0]["evidence"]["timing_known"] is False
    assert item["checks"][0]["evidence"]["started_at_ns"] is None
    assert item["graph"]["coverage"] == "PARTIAL"
    assert item["after"]["capture_failures"] == ["3:READ_FAILED"]
    assert item["candidate"]["flags"] == ["129"]
    assert "divergence" not in item and "ranking" not in item


def test_impact_and_integrity_preserve_separate_counts_and_prefixes(consumer_queries):
    impact = json.loads(json_result(consumer_queries.pages.impact))["result"]
    assert (
        impact["scope_potential_count"] == "2"
        and impact["scope_observed_changed_count"] == "1"
    )
    assert (
        impact["observed_availability"] == "AVAILABLE"
        and impact["starts_truncated"] is False
    )
    assert impact["columns"]["flags"] == ["11"]
    integrity = json.loads(json_result(consumer_queries.pages.integrity))["result"]
    assert integrity["metric_names"] == ["SAME", "CHANGED"]
    assert integrity["columns"]["denominator"] == ["3", "3"]
    assert integrity["columns"]["available"] == [1, 1]
    assert integrity["impact_starts_truncated"] is False
    assert integrity["registry_scope_episode_count"] == "3"


def test_selected_utf8_dictionary_has_exact_byte_offsets_and_control_escaping(catalog):
    page = snapshot_query(catalog([(1, NULL_ID, "é"), (2, NULL_ID, 'x"\n\\')]))
    text = json_result(page)
    names = json.loads(text)["result"]["names"]
    assert names == {
        "name_ids": ["0", "1"],
        "payload_utf8": 'éx"\n\\',
        "offsets": ["0", "2"],
        "lengths": ["2", "4"],
    }
    assert "é" in text and "\\n" in text and "\\\\" in text and '\\"' in text
    assert text.count("\n") == 1
    payload = names["payload_utf8"].encode("utf-8")
    assert payload[int(names["offsets"][1]) :].decode("utf-8") == 'x"\n\\'


def test_large_ids_sentinels_and_known_empty_labels_do_not_lose_precision(catalog):
    page = snapshot_query(catalog([((1 << 63) + 1, NULL_ID, "")]))
    result = json.loads(json_result(page))["result"]
    assert result["columns"]["artifact_id"] == ["9223372036854775809"]
    assert result["columns"]["parent_id"] == ["18446744073709551615"]
    assert result["columns"]["kind_id"] == [0]
    assert result["names"]["lengths"] == ["0"]
    assert result["names"]["payload_utf8"] == ""


def test_unavailable_fine_history_keeps_null_count_and_original_evidence(
    observations,
    after_context,
):
    comparison = compare(
        observations([{"id": 1}]),
        observations(
            [{"id": 1, "value": 43}],
            context=replace(after_context, capture_failures=("3:READ_FAILED",)),
        ),
    )
    page = diff_query(comparison, resolution="value")
    result = json.loads(json_result(page))["result"]
    assert (
        result["availability"] == "UNAVAILABLE"
        and result["reason"] == "DETAIL_NOT_RETAINED"
    )
    assert result["total_count"] is None and result["returned_count"] == "0"
    assert result["next_cursor"] is None and result["requested_resolution"] == "value"
    assert result["after"]["capture_failures"] == ["3:READ_FAILED"]
    assert result["scope_status"] == int(Status.CHANGED)


def test_selection_diagnostics_and_missing_analysis_are_serialized(
    catalog, incident_source
):
    catalog_page = snapshot_query(
        catalog([(1, NULL_ID, "same"), (2, NULL_ID, "same")]),
        selector=ArtifactSelector(name="same"),
    )
    result = json.loads(json_result(catalog_page))["result"]
    assert result["selection"]["status"] == "AMBIGUOUS"
    assert result["selection"]["candidate_ids"] == ["1", "2"]
    assert result["selection"]["artifact_id"] == str(NULL_ID)
    from pipewhy.lineage import IncidentRegistry
    from pipewhy.query import incident_query

    source = incident_source(1)
    page = incident_query(
        IncidentRegistry("d" * 32, source.policy).register(source).registry
    )
    result = json.loads(json_result(page))["result"]
    assert result["analysis_availability"] == "UNAVAILABLE"
    assert result["analysis"]["missing_observation_indices"] == ["0"]
    assert result["analysis"]["items"] == []


def test_mapping_insertion_order_does_not_change_json_bytes(consumer_queries):
    page = consumer_queries.pages.diff
    reversed_columns = dict(reversed(tuple(page.columns.items())))
    assert json_result(page._replace(columns=reversed_columns)) == json_result(page)


def test_snapshot_receipt_roundtrips_c5_metadata_without_changing_counts(catalog):
    metadata = replace(
        catalog([(1, NULL_ID, "one")]).metadata,
        started_at_ns=NULL_ID - 1,
        finished_at_ns=NULL_ID,
        coverage="UNAVAILABLE",
        expected_records=None,
        returned_records=0,
        failures=("READ_FAILED",),
    )
    document = json.loads(json_receipt(metadata))
    assert document["family"] == "scan"
    assert document["result"]["started_at_ns"] == "18446744073709551614"
    assert document["result"]["coverage"]["expected_records"] is None
    assert document["result"]["coverage"]["returned_records"] == "0"
    assert document["result"]["fingerprint"]["algorithm_id"] == ALGORITHM_ID
    assert SnapshotMetadata.from_dict(document["result"]) == metadata


@pytest.mark.parametrize(
    "mode,start,count,total,words",
    [
        (
            Mode.MULTISET,
            NULL_ID,
            2,
            (1 << 256) - 1,
            ["1", "0", str(NULL_ID), "2", *([str(NULL_ID)] * 4)],
        ),
        (Mode.ORDERED, 7, 1, 123, ["1", "1", "7", "1", "123", "0", "0", "0"]),
    ],
)
def test_fingerprint_export_preserves_full_context_and_wire_state(
    mode, start, count, total, words
):
    state = FingerprintState(
        FingerprintContext("0" * 64, mode=mode), start, count, total
    )
    document = json.loads(json_fingerprint(state))
    assert document["family"] == "fingerprint"
    result = document["result"]
    assert result["algorithm"] == ALGORITHM and result["algorithm_id"] == ALGORITHM_ID
    assert result["context"]["context_id"] == state.context.identity
    assert result["context"]["profile_id"] == state.context.profile_id
    assert result["state_words"] == words
    assert (
        FingerprintState.from_words(state.context, array("Q", map(int, words))) == state
    )


@pytest.mark.parametrize("invalid", [None, object(), {}, []])
def test_original_source_objects_are_not_accepted_as_result_roots(invalid):
    with pytest.raises(TypeError, match="C7 page"):
        json_result(invalid)
    with pytest.raises(TypeError, match="SnapshotMetadata"):
        json_receipt(invalid)
    with pytest.raises(TypeError, match="FingerprintState"):
        json_fingerprint(invalid)


@pytest.mark.parametrize("invalid", [-1, NULL_ID + 1])
def test_invalid_scalar_counts_fail_instead_of_wrapping(consumer_queries, invalid):
    with pytest.raises(ValueError, match="uint64"):
        json_result(consumer_queries.pages.diff._replace(total_count=invalid))


class InvalidCode(Enum):
    FLOAT = 1.5


@pytest.mark.parametrize("invalid", [float("nan"), 1.5, object(), InvalidCode.FLOAT])
def test_non_json_control_values_fail_without_repr_or_float_shortcuts(
    consumer_queries, invalid
):
    with pytest.raises(TypeError):
        json_result(consumer_queries.pages.diff._replace(scope_status=invalid))


@pytest.mark.parametrize(
    "invalid",
    [
        memoryview(array("I", [1])),
        memoryview(array("Q", [1, 2, 3, 4]))[::2],
        memoryview(b"1234").cast("B", (2, 2)),
    ],
)
def test_non_contract_array_layouts_reject(consumer_queries, invalid):
    with pytest.raises(TypeError, match="contiguous uint8/uint64"):
        json_result(
            consumer_queries.pages.diff._replace(columns={"artifact_id": invalid})
        )


@pytest.mark.parametrize("invalid", [{1: memoryview(b"")}, {None: "bad-key"}])
def test_non_string_metadata_keys_reject(consumer_queries, invalid):
    columns = dict(consumer_queries.pages.diff.columns)
    columns.update(invalid)
    with pytest.raises(TypeError, match="keys require strings"):
        json_result(consumer_queries.pages.diff._replace(columns=columns))
