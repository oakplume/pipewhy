from array import array
import json

import pytest

from pipewhy.export import text_receipt, text_result, json_result
from pipewhy.model.tables import NULL_ID
from pipewhy.query import diff_query, snapshot_query


def _compact(text):
    return "".join(text.splitlines())


def test_all_six_families_keep_selected_facts_and_full_metadata(consumer_queries):
    for page in (*consumer_queries.pages, consumer_queries.observations):
        text = text_result(page)
        compact = _compact(text)
        assert f"PIPEWHY {page.family.upper()}" in compact
        assert (
            f"Returned {page.returned_count}; matching total {page.total_count}"
            in compact
        )
        assert "Selected table" in compact
        assert "Captured metadata and selected related evidence" in compact
        assert page.query_id in compact and page.next_cursor in compact
        assert all(len(line) <= 100 for line in text.splitlines())
        metadata = json.loads(json_result(page))["result"]
        assert all(name in compact for name in metadata if name != "columns")
        assert text.endswith("\n")


def test_unknown_timing_failed_and_unknown_checks_and_partial_graph_are_visible(
    consumer_queries,
):
    text = _compact(text_result(consumer_queries.pages.incident, width=60))
    assert 'graph.coverage = "PARTIAL"' in text
    assert 'after.capture_failures = ["3:READ_FAILED"]' in text
    assert ".ranking_status = UNKNOWN (3)" in text
    assert ".clock_domain = null" in text
    assert ".checks[0].status = UNKNOWN (2)" in text
    assert ".checks[0].content_status = UNKNOWN (4)" in text
    assert ".checks[0].evidence.kind = DECLARED (0)" in text
    assert ".checks[0].evidence.timing_known = false" in text
    assert ".supports_truncated = true" in text


def test_table_statuses_reasons_and_impact_labels_are_words_not_bare_codes(
    consumer_queries,
):
    diff = text_result(consumer_queries.pages.diff)
    impact = text_result(consumer_queries.pages.impact)
    assert "SAME (0)" in diff and "CHANGED (1)" in diff and "VALUE_CHANGED (1)" in diff
    assert "POTENTIAL" in impact and "OBSERVED_DOWNSTREAM_CHANGE" in impact
    assert "GRAPH_INCOMPLETE" in impact
    assert 'scope_potential_count = "2"' in _compact(impact)
    assert 'scope_observed_changed_count = "1"' in _compact(impact)
    assert "COPY (0)" in text_result(consumer_queries.pages.lineage)


def test_metric_units_unknown_sources_and_na_denominators_remain_explicit(
    consumer_queries, incident_source
):
    first = text_result(consumer_queries.pages.integrity)
    assert "SAME (0)" in first and "CHANGED (1)" in first and "AVAILABLE" in first
    from pipewhy.query import integrity_query

    page = integrity_query(incident_source(1).ranking.divergence.comparison)
    text = _compact(text_result(page))
    assert "UNAVAILABLE" in text and "SOURCE_NOT_SUPPLIED (1)" in text
    assert "N/A" in text
    assert '"episode"' in text and '"observation"' in text and '"artifact"' in text


def test_captured_names_are_bounded_literals_with_empty_and_missing_distinct(
    catalog, consumer_queries
):
    page = snapshot_query(
        catalog([(1, NULL_ID, ""), (2, NULL_ID, "é\n\x1b[31m\u202e")])
    )
    text = text_result(page)
    assert '""' in text and "é" in text
    assert "\x1b" not in text and "\u202e" not in text
    assert "\\u001b" in text and "\\u202e" in text
    without_names = consumer_queries.pages.diff._replace(
        artifact_name_ids=memoryview(array("Q", [NULL_ID, NULL_ID]).tobytes()).cast("Q")
    )
    assert "[unavailable]" in text_result(without_names)
    ascii_text = text_result(page, ascii_only=True)
    assert ascii_text.isascii() and "\\u00e9" in _compact(ascii_text)


def test_wide_characters_and_combining_marks_use_display_width_without_normalizing(
    catalog,
):
    wide = text_result(snapshot_query(catalog([(1, NULL_ID, "漢" * 5)])), width=40)
    primary = wide.split("Captured metadata", 1)[0]
    assert "| 漢漢漢漢 |" in primary and "| 漢漢漢漢漢" not in primary
    combining = text_result(
        snapshot_query(catalog([(1, NULL_ID, "e\u0301" * 9)])), width=40
    )
    assert "| " + "e\u0301" * 8 + " |" in combining
    assert "é" not in combining


def test_zero_rows_unknown_history_and_scope_counts_cannot_look_like_clean_success(
    catalog, incident_source
):
    empty = text_result(snapshot_query(catalog([])))
    assert "Returned 0; matching total 0" in _compact(empty)
    page = diff_query(
        incident_source(1).ranking.divergence.comparison, resolution="value"
    )
    text = _compact(text_result(page))
    assert "UNAVAILABLE" in text and "DETAIL_NOT_RETAINED" in text
    assert "Returned 0; matching total unavailable" in text
    assert 'requested_resolution = "value"' in text and 'resolution = "dataset"' in text
    assert "total_count = null" in text


def test_receipt_preserves_real_snapshot_identity_and_full_accounting(catalog):
    metadata = catalog([(1, NULL_ID, "one")]).metadata
    text = _compact(text_receipt(metadata, width=40, ascii_only=True))
    assert "PIPEWHY SCAN RECEIPT | coverage COMPLETE" in text
    assert metadata.snapshot_id in text
    assert 'coverage.expected_records = "0"' in text
    assert 'coverage.returned_records = "0"' in text
    assert 'fingerprint.algorithm = "blake2b-sum256-v1"' in text
    assert metadata.context.identity in text


def test_resource_budget_is_exact_and_returns_no_shortened_success(catalog):
    page = snapshot_query(catalog([(1, NULL_ID, "a" * 50)]))
    expected = text_result(page, width=40)
    exact_bytes = len(expected.encode("utf-8"))
    assert text_result(page, width=40, max_bytes=exact_bytes) == expected
    with pytest.raises(ValueError, match="max_bytes"):
        text_result(page, width=40, max_bytes=exact_bytes - 1)
    with pytest.raises(ValueError, match="max_bytes"):
        text_result(page, max_bytes=1)
    first = "PIPEWHY SNAPSHOT | AVAILABLE | NONE\n"
    second = "Returned 1; matching total 1; start 0; more False\n"
    with pytest.raises(ValueError, match="Wrapped text output"):
        text_result(page, width=40, max_bytes=len((first + second).encode("utf-8")))


@pytest.mark.parametrize("flags", [0, 1 << 63])
def test_unnamed_flag_bits_are_numeric_instead_of_falsely_named_none(
    consumer_queries, flags
):
    page = consumer_queries.pages.diff
    columns = {
        **page.columns,
        "flags": memoryview(array("Q", [flags, flags]).tobytes()).cast("Q"),
    }
    text = text_result(page._replace(columns=columns))
    panel = next(part for part in text.split("Selected table ") if "| flags " in part)
    rows = [
        line.split("|")[1:-1] for line in panel.splitlines() if line.startswith("|")
    ]
    column = next(i for i, name in enumerate(rows[0]) if name.strip() == "flags")
    assert [row[column].strip() for row in rows[1:]] == [str(flags), str(flags)]


@pytest.mark.parametrize("width", [0, 39, 241, True, 1.5])
def test_invalid_width_rejects(consumer_queries, width):
    with pytest.raises(ValueError, match="width"):
        text_result(consumer_queries.pages.snapshot, width=width)


@pytest.mark.parametrize("budget", [0, -1, True, NULL_ID + 1, 1.5])
def test_invalid_budget_rejects(consumer_queries, budget):
    with pytest.raises(ValueError, match="max_bytes"):
        text_result(consumer_queries.pages.snapshot, max_bytes=budget)


@pytest.mark.parametrize("flag", [None, 1, "yes"])
def test_ascii_option_requires_boolean(consumer_queries, flag):
    with pytest.raises(ValueError, match="ascii_only"):
        text_result(consumer_queries.pages.snapshot, ascii_only=flag)


@pytest.mark.parametrize("source", [None, object(), {}, []])
def test_original_sources_are_not_text_renderer_inputs(source):
    with pytest.raises(TypeError, match="C7 page"):
        text_result(source)
    with pytest.raises(TypeError, match="SnapshotMetadata"):
        text_receipt(source)
