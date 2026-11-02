import csv
from hashlib import sha256
from io import StringIO
import json

import pytest

from pipewhy.export import csv_result, json_result
from pipewhy.model.tables import NULL_ID
from pipewhy.query import diff_query, snapshot_query


def test_all_families_reconstruct_losslessly_from_table_and_companion(consumer_queries):
    for page in (*consumer_queries.pages, consumer_queries.observations):
        bundle = csv_result(page)
        companion = json.loads(bundle.metadata)
        assert companion["format"] == "pipewhy.csv-metadata"
        assert companion["version"] == companion["query_schema_version"] == "1.0"
        assert companion["family"] == page.family
        primary = companion["primary"]
        assert primary["encoding"] == "utf-8" and primary["line_ending"] == "CRLF"
        assert primary["sha256"] == sha256(bundle.text.encode("utf-8")).hexdigest()
        assert primary["row_count"] == str(page.returned_count)
        reader = csv.DictReader(StringIO(bundle.text, newline=""))
        assert reader.fieldnames == sorted(page.columns)
        rows = list(reader)
        assert len(rows) == page.returned_count
        columns = {
            entry["name"]: [
                (
                    int(row[entry["name"]])
                    if entry["dtype"] == "uint8"
                    else row[entry["name"]]
                )
                for row in rows
            ]
            for entry in primary["columns"]
        }
        assert "columns" not in companion["result"]
        restored = {**companion["result"], "columns": columns}
        assert restored == json.loads(json_result(page))["result"]


def test_csv_has_a_real_header_and_rows_with_exact_sentinel_text(consumer_queries):
    bundle = csv_result(consumer_queries.pages.snapshot)
    assert bundle.text == (
        "artifact_id,kind_id,name_id,parent_id\r\n"
        "1,0,0,18446744073709551615\r\n"
        "2,0,1,1\r\n"
    )
    assert not bundle.text.startswith("#")


def test_selected_label_quotes_controls_and_unicode_survive_companion(catalog):
    label = 'quote",comma\nslash\\é'
    page = snapshot_query(catalog([(1, NULL_ID, label)]))
    bundle = csv_result(page)
    names = json.loads(bundle.metadata)["result"]["names"]
    assert names["payload_utf8"] == label
    assert names["offsets"] == ["0"]
    assert names["lengths"] == [str(len(label.encode("utf-8")))]
    assert len(list(csv.DictReader(StringIO(bundle.text, newline="")))) == 1
    assert bundle.metadata.count("\n") == 1


def test_header_quoting_handles_caller_supplied_delimiter_quote_and_newline(
    consumer_queries,
):
    page = consumer_queries.pages.snapshot
    header = 'field,"line\nend'
    columns = {**page.columns, header: page.columns["artifact_id"]}
    bundle = csv_result(page._replace(columns=columns))
    reader = csv.DictReader(StringIO(bundle.text, newline=""))
    rows = list(reader)
    assert reader.fieldnames == sorted(columns)
    assert [row[header] for row in rows] == ["1", "2"]
    assert '"field,""line\nend"' in bundle.text


def test_available_empty_is_header_only_with_explicit_zero(catalog):
    bundle = csv_result(snapshot_query(catalog([])))
    assert list(csv.reader(StringIO(bundle.text, newline=""))) == [
        ["artifact_id", "kind_id", "name_id", "parent_id"]
    ]
    metadata = json.loads(bundle.metadata)
    assert metadata["primary"]["row_count"] == "0"
    assert metadata["result"]["availability"] == "AVAILABLE"
    assert metadata["result"]["total_count"] == "0"


def test_unavailable_history_is_not_misrepresented_by_an_empty_csv(incident_source):
    source = incident_source(1)
    page = diff_query(source.ranking.divergence.comparison, resolution="value")
    bundle = csv_result(page)
    assert list(csv.DictReader(StringIO(bundle.text, newline=""))) == []
    metadata = json.loads(bundle.metadata)["result"]
    assert (
        metadata["availability"] == "UNAVAILABLE"
        and metadata["reason"] == "DETAIL_NOT_RETAINED"
    )
    assert metadata["total_count"] is None and metadata["returned_count"] == "0"


def test_mapping_order_does_not_change_either_artifact(consumer_queries):
    page = consumer_queries.pages.diff
    assert csv_result(
        page._replace(columns=dict(reversed(tuple(page.columns.items()))))
    ) == csv_result(page)


def test_large_unsigned_values_never_roundtrip_through_float(catalog):
    identifier = (1 << 63) + 1
    bundle = csv_result(snapshot_query(catalog([(identifier, NULL_ID, "large")])))
    row = next(csv.DictReader(StringIO(bundle.text, newline="")))
    assert row["artifact_id"] == "9223372036854775809"
    assert int(row["artifact_id"]) == identifier
    assert row["parent_id"] == "18446744073709551615"


def test_unequal_primary_columns_fail_instead_of_truncating_rows(consumer_queries):
    page = consumer_queries.pages.snapshot
    columns = {**page.columns, "kind_id": page.columns["kind_id"][:1]}
    with pytest.raises(ValueError, match="zip"):
        csv_result(page._replace(columns=columns))


@pytest.mark.parametrize("invalid", [None, object(), {}, []])
def test_non_query_sources_are_not_csv_inputs(invalid):
    with pytest.raises(TypeError, match="C7 page"):
        csv_result(invalid)
