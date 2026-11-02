from array import array
import base64
import json

import pytest

from pipewhy.compare.drill import Availability
from pipewhy.compare.results import freeze_columns
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, QueryReason, snapshot_query
from pipewhy.query.paging import content_identity, page_window


def _token(value, *, pretty=False):
    raw = json.dumps(
        value, sort_keys=True, separators=None if pretty else (",", ":")
    ).encode()
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def test_pages_are_sorted_bounded_and_keep_original_name_ids(catalog):
    source = catalog(
        [
            (9, NULL_ID, "root"),
            (3, 9, "third"),
            (1, 9, "first"),
            (7, 9, "seventh"),
            (5, 9, "fifth"),
        ]
    )
    first = snapshot_query(source, limit=2)
    assert first.schema_version == "1.0" and first.family == "snapshot"
    assert (
        first.availability is Availability.AVAILABLE
        and first.reason is QueryReason.NONE
    )
    assert first.metadata is source.metadata and first.discovery_complete
    assert first.metadata.resolution == "dataset"
    assert first.selection is None and first.start == 0 and first.limit == 2
    assert first.columns["artifact_id"].tolist() == [1, 3]
    assert first.columns["name_id"].tolist() == [2, 1]
    assert first.names.name_ids.tolist() == [1, 2]
    assert first.names.resolve(2) == "first" and first.names.resolve(1) == "third"
    assert first.names.payload.tobytes() == b"thirdfirst"
    assert first.total_count == 5 and first.returned_count == 2 and first.truncated
    assert first.next_cursor == _token(
        {"version": "query-cursor-v1", "query_id": first.query_id, "position": "2"}
    )
    middle = snapshot_query(source, limit=2, cursor=first.next_cursor)
    last = snapshot_query(source, limit=2, cursor=middle.next_cursor)
    assert middle.columns["artifact_id"].tolist() == [5, 7]
    assert last.columns["artifact_id"].tolist() == [9]
    assert last.returned_count == 1 and last.start == 4 and not last.truncated
    assert last.next_cursor is None
    assert {name: view.format for name, view in first.columns.items()} == {
        "artifact_id": "Q",
        "parent_id": "Q",
        "kind_id": "B",
        "name_id": "Q",
    }
    assert all(
        view.readonly and type(view.obj) is bytes
        for view in (*first.columns.values(), *first.names)
    )
    assert not hasattr(first.columns, "__setitem__")


def test_complete_absence_is_available_empty_but_ambiguous_or_unknown_is_not(catalog):
    source = catalog([(1, NULL_ID, "same"), (2, NULL_ID, "same")])
    empty = snapshot_query(source, ArtifactSelector(artifact_id=99))
    assert (
        empty.availability is Availability.AVAILABLE
        and empty.reason is QueryReason.NO_MATCH
    )
    assert empty.returned_count == empty.total_count == 0 and not empty.truncated
    ambiguous = snapshot_query(source, ArtifactSelector(name="same"))
    assert ambiguous.availability is Availability.UNAVAILABLE
    assert ambiguous.reason is QueryReason.AMBIGUOUS_SELECTION
    assert ambiguous.returned_count == 0 and ambiguous.total_count == 2
    assert (
        ambiguous.selection is not None
        and ambiguous.selection.candidate_ids.tolist() == [1, 2]
    )
    partial = snapshot_query(
        catalog([(1, NULL_ID, "one")], complete=False), ArtifactSelector(name="one")
    )
    assert partial.availability is Availability.UNAVAILABLE
    assert partial.reason is QueryReason.SELECTION_UNAVAILABLE
    assert partial.total_count == 1 and partial.returned_count == 0
    represented = snapshot_query(catalog([(1, NULL_ID, "one")], complete=False))
    assert (
        represented.availability is Availability.AVAILABLE
        and not represented.discovery_complete
    )


def test_selected_snapshot_and_capture_failures_survive_bounded_view(catalog):
    source = catalog(
        [(1, NULL_ID, "root"), (2, 1, "child")],
        changes={
            "coverage": "PARTIAL",
            "expected_records": 1,
            "failures": ("READ_FAILED",),
            "resolution": "value",
        },
    )
    result = snapshot_query(source, ArtifactSelector(path=("root", "child")), limit=1)
    assert result.availability is Availability.AVAILABLE
    assert result.columns["artifact_id"].tolist() == [2]
    assert result.metadata.coverage == "PARTIAL" and result.metadata.failures == (
        "READ_FAILED",
    )
    assert result.metadata.resolution == "value" and result.selection is not None
    assert result.metadata.context is source.metadata.context


def test_label_budget_counts_unique_utf8_bytes_and_refuses_silent_truncation(catalog):
    source = catalog([(1, NULL_ID, "é"), (2, NULL_ID, "é")])
    result = snapshot_query(source, limit=2, max_label_bytes=2)
    assert result.availability is Availability.AVAILABLE
    assert (
        result.names.lengths.tolist() == [2]
        and result.names.payload.tobytes() == "é".encode()
    )
    assert result.returned_count == 2 and result.names.name_ids.tolist() == [0]
    assert result.max_label_bytes == 2
    unavailable = snapshot_query(source, max_label_bytes=1)
    assert unavailable.availability is Availability.UNAVAILABLE
    assert unavailable.reason is QueryReason.LABEL_BUDGET_EXCEEDED
    assert unavailable.total_count == 2 and unavailable.returned_count == 0
    assert unavailable.max_label_bytes == 1
    assert unavailable.next_cursor is None and not unavailable.truncated
    assert all(len(view) == 0 for view in unavailable.names)


def test_labels_outside_returned_page_are_not_expanded(catalog, monkeypatch):
    source = catalog([(1, NULL_ID, "small"), (2, NULL_ID, "x" * 100)])
    calls = []
    original = type(source).resolve_name

    def selected_only(self, identifier):
        calls.append(identifier)
        assert identifier == 0
        return original(self, identifier)

    monkeypatch.setattr(type(source), "resolve_name", selected_only)
    result = snapshot_query(source, limit=1, max_label_bytes=5)
    assert result.returned_count == 1 and result.truncated and calls == [0]


@pytest.mark.parametrize("name_id", [None, True, -1, 99, NULL_ID])
def test_only_selected_name_ids_can_be_resolved(catalog, name_id):
    names = snapshot_query(catalog([(1, NULL_ID, "name")])).names
    with pytest.raises(KeyError):
        names.resolve(name_id)


@pytest.mark.parametrize(
    "change",
    [
        "snapshot",
        "scope",
        "namespace",
        "version",
        "discovery",
        "columns",
        "names",
        "limit",
        "budget",
        "selector",
    ],
)
def test_cursors_reject_changed_context_content_selection_or_limits(catalog, change):
    rows = [(1, NULL_ID, "a"), (2, NULL_ID, "b"), (3, NULL_ID, "c")]
    source = catalog(rows)
    first = snapshot_query(source, limit=1)
    other, query_limit, label_budget, selector = source, 1, 1048576, None
    if change in ("snapshot", "scope", "namespace", "version"):
        field = {
            "snapshot": "snapshot_id",
            "scope": "scope",
            "namespace": "source_namespace",
            "version": "source_version",
        }[change]
        other = catalog(
            rows, changes={field: "f" * 32 if change == "snapshot" else "other"}
        )
    elif change == "discovery":
        other = catalog(rows, complete=False)
    elif change == "columns":
        other = catalog([(1, NULL_ID, "a"), (2, 1, "b"), (3, NULL_ID, "c")])
    elif change == "names":
        other = catalog([(1, NULL_ID, "changed"), *rows[1:]])
    elif change == "limit":
        query_limit = 2
    elif change == "budget":
        label_budget = 9
    else:
        selector = ArtifactSelector(artifact_id=2)
    with pytest.raises(ValueError, match="stale query cursor"):
        snapshot_query(
            other,
            selector,
            cursor=first.next_cursor,
            limit=query_limit,
            max_label_bytes=label_budget,
        )


def test_identical_reopened_input_accepts_cursor(catalog):
    rows = [(1, NULL_ID, "a"), (2, NULL_ID, "b")]
    first = snapshot_query(catalog(rows), limit=1)
    resumed = snapshot_query(catalog(rows), limit=1, cursor=first.next_cursor)
    assert resumed.columns["artifact_id"].tolist() == [2]
    assert resumed.query_id == first.query_id and resumed.next_cursor is None


@pytest.mark.parametrize("cursor", ["", "!bad!", "é", "x" * 1025, 1, "W10", "bnVsbA"])
def test_malformed_cursor_tokens_are_rejected(catalog, cursor):
    with pytest.raises(ValueError):
        snapshot_query(catalog([]), cursor=cursor)


@pytest.mark.parametrize(
    "position",
    [0, True, "", "-1", "01", "١", "9" * 21, str(NULL_ID + 1), "0", "3", "99"],
)
def test_cursor_positions_are_canonical_and_inside_result(catalog, position):
    source = catalog([(1, NULL_ID, "a"), (2, NULL_ID, "b"), (3, NULL_ID, "c")])
    first = snapshot_query(source, limit=1)
    cursor = _token(
        {"version": "query-cursor-v1", "query_id": first.query_id, "position": position}
    )
    with pytest.raises(ValueError):
        snapshot_query(source, limit=1, cursor=cursor)


@pytest.mark.parametrize("change", ["version", "extra", "pretty", "padding"])
def test_cursor_version_and_canonical_framing_are_enforced(catalog, change):
    source = catalog([(1, NULL_ID, "a"), (2, NULL_ID, "b")])
    first = snapshot_query(source, limit=1)
    value = {"version": "query-cursor-v1", "query_id": first.query_id, "position": "1"}
    if change == "version":
        value["version"] = "query-cursor-v2"
    elif change == "extra":
        value["extra"] = "unexpected"
    cursor = _token(value, pretty=change == "pretty") + (
        "=" if change == "padding" else ""
    )
    with pytest.raises(ValueError):
        snapshot_query(source, limit=1, cursor=cursor)


def test_an_unavailable_selection_cannot_be_manually_continued(catalog):
    source = catalog([(1, NULL_ID, "same"), (2, NULL_ID, "same")])
    selector = ArtifactSelector(name="same")
    first = snapshot_query(source, selector, limit=1)
    cursor = _token(
        {"version": "query-cursor-v1", "query_id": first.query_id, "position": "1"}
    )
    with pytest.raises(ValueError, match="Unavailable selection"):
        snapshot_query(source, selector, limit=1, cursor=cursor)


@pytest.mark.parametrize(
    "options",
    [
        {"limit": 0},
        {"limit": True},
        {"limit": 100001},
        {"max_label_bytes": 0},
        {"max_label_bytes": True},
        {"max_label_bytes": NULL_ID + 1},
    ],
)
def test_invalid_page_resource_bounds_fail(catalog, options):
    with pytest.raises(ValueError):
        snapshot_query(catalog([]), **options)


@pytest.mark.parametrize("invalid", [None, object()])
def test_snapshot_pages_require_validated_catalog(invalid):
    with pytest.raises(TypeError, match="ArtifactCatalog"):
        snapshot_query(invalid)


@pytest.mark.parametrize("count", [-1, True, NULL_ID + 1])
def test_window_count_cannot_wrap_or_use_boolean(count):
    with pytest.raises(ValueError, match="row count must be uint64"):
        page_window("a" * 64, count)


def test_result_freezer_preserves_byte_columns_and_rejects_wrong_widths():
    frozen = freeze_columns(
        {"kind_id": array("B", [255]), "artifact_id": array("Q", [NULL_ID - 1])}
    )
    assert frozen["kind_id"].format == "B" and frozen["kind_id"].tolist() == [255]
    assert frozen["artifact_id"].tolist() == [NULL_ID - 1]
    with pytest.raises(TypeError, match="uint8 or uint64"):
        freeze_columns({"artifact_id": array("I", [1, 2])})


def test_source_identity_matches_literal_framing_vector_and_distinguishes_types():
    columns = {"b": array("Q", [2]), "a": array("B", [1])}
    identity = content_identity({"caption": "é"}, columns)
    assert (
        identity == "2c500477dba8a2d54a87216af915df99718348f5777b6b3eae14513d32b51c8a"
    )
    assert (
        content_identity({"caption": "é"}, {"a": columns["a"], "b": columns["b"]})
        == identity
    )
    byte_words = array("B", b"\x02\x00\x00\x00\x00\x00\x00\x00")
    assert (
        content_identity({"caption": "é"}, {"a": columns["a"], "b": byte_words})
        != identity
    )
