from dataclasses import replace

import pytest

from pipewhy.compare import Availability, Reason, Status, compare
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, QueryReason, diff_query, snapshot_query
from pipewhy.normalize.profiles import Profile


@pytest.mark.parametrize("requested", ["record", "value"])
def test_finer_uncaptured_history_is_unavailable_not_successful_empty(
    diff_inputs, requested
):
    result, names = diff_inputs()
    page = diff_query(result, catalog=names, resolution=requested)
    assert page.requested_resolution == requested and page.resolution == "dataset"
    assert page.before.resolution == page.after.resolution == "dataset"
    assert page.availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.DETAIL_NOT_RETAINED
    assert page.scope_status is result.overall and page.scope_reason is result.reason
    assert page.scope_row_count == 3 and page.total_count is None
    assert page.returned_count == 0 and page.next_cursor is None
    assert not page.names.payload and not page.artifact_name_ids


@pytest.mark.parametrize("missing_side", ["before", "after", "both"])
def test_either_endpoint_missing_retention_prevents_historical_value_request(
    diff_inputs, comparison_context, after_context, missing_side
):
    before_context = replace(
        comparison_context,
        resolution="dataset" if missing_side in ("before", "both") else "value",
    )
    current_context = replace(
        after_context,
        resolution="dataset" if missing_side in ("after", "both") else "value",
    )
    result, _ = diff_inputs(
        before_context=before_context, current_context=current_context
    )
    page = diff_query(result, resolution="value")
    assert (
        page.availability is Availability.UNAVAILABLE
        and page.reason is QueryReason.DETAIL_NOT_RETAINED
    )
    assert page.before is before_context and page.after is current_context


def test_retained_finer_input_requires_its_materialized_comparison(
    diff_inputs, comparison_context, after_context
):
    result, _ = diff_inputs(
        before_context=replace(comparison_context, resolution="value"),
        current_context=replace(after_context, resolution="value"),
    )
    page = diff_query(result, resolution="record")
    assert page.requested_resolution == "record" and page.resolution == "dataset"
    assert page.before.resolution == page.after.resolution == "value"
    assert page.availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.COMPARISON_DETAIL_NOT_SUPPLIED
    assert page.total_count is None and page.returned_count == 0


def test_precomputed_unavailable_fine_comparison_keeps_unavailability(
    observations, after_context
):
    before, after = observations([{"id": 1}]), observations(
        [{"id": 1}], context=after_context
    )
    result = compare(before, after, resolution="value")
    assert (
        result.reason is Reason.RESOLUTION_UNAVAILABLE
        and not result.columns["artifact_id"]
    )
    page = diff_query(result)
    assert page.requested_resolution == page.resolution == "value"
    assert page.availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.DETAIL_NOT_RETAINED and page.total_count is None
    assert (
        page.scope_status is Status.UNKNOWN
        and page.scope_reason is Reason.RESOLUTION_UNAVAILABLE
    )


def test_actual_materialized_fine_rows_can_be_inspected_without_live_source(
    observations, comparison_context, after_context
):
    before = observations(
        [{"id": 1, "level": 2}],
        context=replace(comparison_context, resolution="record"),
    )
    after = observations(
        [{"id": 1, "level": 2, "value": 43}],
        context=replace(after_context, resolution="record"),
    )
    result = compare(before, after, resolution="record")
    page = diff_query(result, resolution="record")
    assert page.availability is Availability.AVAILABLE
    assert page.requested_resolution == page.resolution == "record"
    assert page.columns["level"].tolist() == [2]
    assert page.columns["status"].tolist() == [Status.CHANGED]
    with pytest.raises(ValueError, match="Coarser resolution"):
        diff_query(result, resolution="dataset")


def test_resolution_request_binds_cursor(diff_inputs):
    result, _ = diff_inputs()
    first = diff_query(result, limit=1)
    same = diff_query(result, resolution="dataset", limit=1, cursor=first.next_cursor)
    assert same.start == 1
    with pytest.raises(ValueError, match="stale query"):
        diff_query(result, resolution="value", limit=1, cursor=first.next_cursor)


@pytest.mark.parametrize("invalid", ["row", "", True, 2, [], {}])
def test_invalid_resolution_request_rejects(diff_inputs, invalid):
    result, _ = diff_inputs()
    with pytest.raises(ValueError, match="Unsupported requested query resolution"):
        diff_query(result, resolution=invalid)


@pytest.fixture
def diff_inputs(observations, after_context, catalog):
    def build(
        *, before_rows=None, after_rows=None, before_context=None, current_context=None
    ):
        before_rows = (
            [{"id": 1}, {"id": 2}, {"id": 3}] if before_rows is None else before_rows
        )
        after_rows = (
            [{"id": 1}, {"id": 2, "value": 43}, {"id": 3, "status": 2}]
            if after_rows is None
            else after_rows
        )
        before = observations(before_rows, context=before_context)
        after = observations(
            after_rows,
            context=after_context if current_context is None else current_context,
        )
        result = compare(before, after)
        names = catalog([(1, NULL_ID, "one"), (2, 1, "two"), (3, 1, "three")])
        return result, names

    return build


def test_diff_pages_preserve_original_rows_context_and_global_uncertainty(diff_inputs):
    result, catalog = diff_inputs()
    first = diff_query(result, catalog=catalog, limit=1)
    assert first.family == "diff" and first.schema_version == "1.0"
    assert first.before is result.before and first.after is result.after
    assert first.scope_status is result.overall and first.scope_reason is result.reason
    assert first.resolution == result.resolution
    assert first.scope_row_count == first.total_count == 3
    assert first.returned_count == 1 and first.truncated and first.start == 0
    assert first.limit == 1 and first.max_label_bytes == 1048576
    assert first.availability is first.name_availability is Availability.AVAILABLE
    assert first.names_source is catalog.metadata and first.names_discovery_complete
    assert first.artifact_name_ids.tolist() == [0] and first.names.resolve(0) == "one"
    assert first.missing_name_count == 0 and first.selection_diagnostics is None
    second = diff_query(result, catalog=catalog, limit=1, cursor=first.next_cursor)
    third = diff_query(result, catalog=catalog, limit=1, cursor=second.next_cursor)
    assert second.columns["artifact_id"].tolist() == [2]
    assert second.columns["status"].tolist() == [Status.CHANGED]
    assert second.columns["reason"].tolist() == [Reason.VALUE_CHANGED]
    assert third.columns["artifact_id"].tolist() == [3]
    assert third.columns["status"].tolist() == [Status.UNKNOWN]
    assert third.columns["reason"].tolist() == [Reason.READ_ERROR]
    assert third.next_cursor is None and not third.truncated
    for name, values in third.columns.items():
        assert values.tolist() == result.columns[name][2:3].tolist()
        assert values.readonly and type(values.obj) is bytes
    assert third.artifact_name_ids.readonly
    assert not hasattr(first.columns, "__setitem__")


def test_without_name_catalog_data_facts_remain_available(diff_inputs):
    result, _ = diff_inputs()
    page = diff_query(result, ArtifactSelector(artifact_id=2))
    assert page.availability is Availability.AVAILABLE
    assert page.name_availability is Availability.UNAVAILABLE
    assert page.names_source is page.names_discovery_complete is None
    assert page.columns["status"].tolist() == [Status.CHANGED]
    assert page.artifact_name_ids.tolist() == [NULL_ID] and page.missing_name_count == 1
    assert all(len(view) == 0 for view in page.names)
    assert page.selector == ArtifactSelector(artifact_id=2)


def test_removed_artifact_is_not_erased_by_after_name_catalog(
    diff_inputs, catalog, after_context
):
    result, before_names = diff_inputs(
        before_rows=[{"id": 1}, {"id": 2}], after_rows=[{"id": 1}]
    )
    after_names = catalog(
        [(1, NULL_ID, "one")],
        changes={
            "snapshot_id": after_context.snapshot_id,
            "source_version": after_context.source_version,
        },
    )
    page = diff_query(result, ArtifactSelector(artifact_id=2), catalog=after_names)
    assert page.availability is Availability.AVAILABLE
    assert page.columns["status"].tolist() == [Status.REMOVED]
    assert (
        page.missing_name_count == 1
        and page.name_availability is Availability.UNAVAILABLE
    )
    named = diff_query(result, ArtifactSelector(name="two"), catalog=before_names)
    assert named.columns["artifact_id"].tolist() == [2]
    assert named.names.resolve(named.artifact_name_ids[0]) == "two"
    absent_after = diff_query(result, ArtifactSelector(name="two"), catalog=after_names)
    assert (
        absent_after.availability is Availability.AVAILABLE
        and absent_after.total_count == 0
    )
    assert absent_after.reason is QueryReason.NO_MATCH


@pytest.mark.parametrize(
    "selector", [ArtifactSelector(name="two"), ArtifactSelector(path=("one", "two"))]
)
def test_names_and_paths_use_only_the_explicit_pinned_catalog(diff_inputs, selector):
    result, catalog = diff_inputs()
    named = diff_query(result, selector, catalog=catalog)
    assert named.columns["artifact_id"].tolist() == [2]
    assert (
        named.selection_diagnostics is not None
        and named.selection_diagnostics.metadata is catalog.metadata
    )
    missing = diff_query(result, selector)
    assert missing.availability is Availability.UNAVAILABLE
    assert missing.reason is QueryReason.LABEL_CATALOG_UNAVAILABLE
    assert missing.total_count is None and missing.returned_count == 0


def test_ambiguous_and_partial_name_selection_are_not_empty_success(
    diff_inputs, catalog
):
    result, _ = diff_inputs()
    duplicate = catalog([(1, NULL_ID, "same"), (2, NULL_ID, "same")])
    partial = catalog([(2, NULL_ID, "same")], complete=False)
    for source, reason in (
        (duplicate, QueryReason.AMBIGUOUS_SELECTION),
        (partial, QueryReason.SELECTION_UNAVAILABLE),
    ):
        page = diff_query(result, ArtifactSelector(name="same"), catalog=source)
        assert page.availability is Availability.UNAVAILABLE and page.reason is reason
        assert (
            page.total_count is None
            and page.returned_count == 0
            and page.next_cursor is None
        )
        assert page.selection_diagnostics is not None


def test_missing_ids_need_complete_discovery_and_requested_projection(
    diff_inputs, after_context
):
    result, _ = diff_inputs()
    absent = diff_query(result, ArtifactSelector(artifact_id=99))
    assert (
        absent.availability is Availability.AVAILABLE
        and absent.reason is QueryReason.NO_MATCH
    )
    assert absent.total_count == 0
    partial, _ = diff_inputs(
        current_context=replace(after_context, discovery_complete=False)
    )
    unknown = diff_query(partial, ArtifactSelector(artifact_id=99))
    assert (
        unknown.availability is Availability.UNAVAILABLE and unknown.total_count is None
    )
    assert unknown.reason is QueryReason.SELECTION_UNAVAILABLE
    coarse, _ = diff_inputs(current_context=replace(after_context, resolution="value"))
    unavailable = diff_query(coarse, ArtifactSelector(artifact_id=99))
    assert unavailable.availability is Availability.UNAVAILABLE


def test_known_catalog_artifact_outside_conservative_node_view_is_unavailable(
    diff_inputs, catalog
):
    result, _ = diff_inputs(before_rows=[{"id": 1}], after_rows=[{"id": 1}])
    retained = catalog(
        [(1, NULL_ID, "one"), (2, 1, "retained-value")], changes={"resolution": "value"}
    )
    page = diff_query(result, ArtifactSelector(name="retained-value"), catalog=retained)
    assert page.availability is Availability.UNAVAILABLE and page.total_count is None
    assert page.reason is QueryReason.SELECTION_UNAVAILABLE
    assert (
        page.selection_diagnostics is not None
        and page.selection_diagnostics.artifact_id == 2
    )


def test_incompatible_context_is_visible_even_without_comparison_rows(
    diff_inputs, after_context
):
    result, _ = diff_inputs(
        current_context=replace(after_context, source_namespace="other")
    )
    page = diff_query(result)
    assert page.availability is Availability.AVAILABLE
    assert page.reason is QueryReason.CONTEXT_INCOMPARABLE
    assert (
        page.scope_status is Status.INCOMPARABLE
        and page.scope_reason is Reason.NAMESPACE_MISMATCH
    )
    assert page.total_count == page.returned_count == 0
    selected = diff_query(result, ArtifactSelector(artifact_id=1))
    assert selected.availability is Availability.UNAVAILABLE
    assert (
        selected.reason is QueryReason.CONTEXT_INCOMPARABLE
        and selected.total_count is None
    )


def test_capture_failures_are_retained_when_selected_row_is_same(
    diff_inputs, after_context
):
    result, catalog = diff_inputs(
        current_context=replace(after_context, capture_failures=("UNRELATED_FAILURE",))
    )
    page = diff_query(result, ArtifactSelector(artifact_id=1), catalog=catalog)
    assert page.columns["status"].tolist() == [Status.SAME]
    assert page.after.capture_failures == ("UNRELATED_FAILURE",)
    assert page.scope_status is result.overall and page.scope_row_count == 3


def test_label_budget_failure_keeps_context_and_match_count(diff_inputs):
    result, catalog = diff_inputs()
    page = diff_query(result, catalog=catalog, max_label_bytes=1)
    assert page.availability is page.name_availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.LABEL_BUDGET_EXCEEDED
    assert (
        page.total_count == 3 and page.returned_count == 0 and page.next_cursor is None
    )
    assert page.scope_status is result.overall and page.max_label_bytes == 1
    assert page.artifact_name_ids.tolist() == []


@pytest.mark.parametrize(
    "changes",
    [
        {"snapshot_id": "f" * 32},
        {"source_namespace": "other"},
        {"source_version": "other"},
        {"scope": "other"},
    ],
)
def test_wrong_pinned_name_catalog_is_rejected(diff_inputs, catalog, changes):
    result, _ = diff_inputs()
    wrong = catalog([(1, NULL_ID, "one")], changes=changes)
    with pytest.raises(ValueError, match="pinned comparison"):
        diff_query(result, catalog=wrong)


def test_catalog_fingerprint_and_retention_must_bind_context(
    diff_inputs, catalog, comparison_context
):
    result, _ = diff_inputs(
        before_context=replace(comparison_context, resolution="value")
    )
    coarse = catalog([(1, NULL_ID, "one")])
    with pytest.raises(ValueError, match="pinned comparison"):
        diff_query(result, catalog=coarse)
    logical = catalog(
        [(1, NULL_ID, "one")],
        changes={
            "context": replace(
                comparison_context.fingerprint, profile_id=Profile.LOGICAL.identity
            )
        },
    )
    dataset_result, _ = diff_inputs()
    with pytest.raises(ValueError, match="pinned comparison"):
        diff_query(dataset_result, catalog=logical)


@pytest.mark.parametrize(
    "change",
    ["rows", "context", "catalog", "selector", "limit", "budget", "snapshot-family"],
)
def test_diff_cursor_cannot_cross_changed_inputs_or_families(
    diff_inputs, after_context, catalog, change
):
    result, names = diff_inputs()
    first = diff_query(result, catalog=names, limit=1)
    other_result, other_names, selector, limit, budget = result, names, None, 1, 1048576
    cursor = first.next_cursor
    if change == "rows":
        other_result, _ = diff_inputs(
            after_rows=[
                {"id": 1, "value": 43},
                {"id": 2, "value": 43},
                {"id": 3, "status": 2},
            ]
        )
    elif change == "context":
        other_result, _ = diff_inputs(
            current_context=replace(after_context, snapshot_id="f" * 32)
        )
    elif change == "catalog":
        other_names = catalog([(1, NULL_ID, "renamed"), (2, 1, "two"), (3, 1, "three")])
    elif change == "selector":
        selector = ArtifactSelector(artifact_id=2)
    elif change == "limit":
        limit = 2
    elif change == "budget":
        budget = 99
    else:
        cursor = snapshot_query(names, limit=1).next_cursor
    with pytest.raises(ValueError, match="stale query cursor"):
        diff_query(
            other_result,
            selector,
            catalog=other_names,
            limit=limit,
            cursor=cursor,
            max_label_bytes=budget,
        )


@pytest.mark.parametrize("invalid", [None, object()])
def test_diff_queries_require_validated_result_and_catalog(diff_inputs, invalid):
    with pytest.raises(TypeError, match="ComparisonResult"):
        diff_query(invalid)
    if invalid is not None:
        result, _ = diff_inputs()
        with pytest.raises(TypeError, match="ArtifactCatalog"):
            diff_query(result, catalog=invalid)


@pytest.mark.parametrize("invalid", [object(), "two"])
def test_diff_queries_require_typed_selector(diff_inputs, invalid):
    result, _ = diff_inputs()
    with pytest.raises(TypeError, match="ArtifactSelector"):
        diff_query(result, invalid)


@pytest.mark.parametrize("budget", [0, True, NULL_ID + 1])
def test_diff_label_budget_is_explicit_and_bounded(diff_inputs, budget):
    result, _ = diff_inputs()
    with pytest.raises(ValueError, match="positive uint64"):
        diff_query(result, max_label_bytes=budget)
