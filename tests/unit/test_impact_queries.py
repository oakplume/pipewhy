from dataclasses import replace

import pytest

from pipewhy.compare import Availability, Reason, Status
from pipewhy.lineage import ImpactFlags, LineageIndex, divergence_candidates, impact
from pipewhy.model.tables import NULL_ID
from pipewhy.query import QueryReason, impact_query


@pytest.fixture
def impact_inputs(lineage_graph, observations, after_context, catalog):
    index = LineageIndex(
        lineage_graph(
            [5, 1, 4, 3, 2],
            [
                (i, source, target, 0, 0, NULL_ID)
                for i, (source, target) in enumerate(
                    [(1, 2), (2, 3), (3, 2), (1, 4), (4, 5)]
                )
            ],
        )
    )
    before = observations([{"id": i} for i in range(1, 5)])
    after = observations(
        [{"id": 1}, {"id": 2, "value": 43}, {"id": 3, "status": 2}, {"id": 4}],
        context=after_context,
    )
    divergence = divergence_candidates(index, before, after)
    names = catalog([(i, NULL_ID, f"name-{i}") for i in range(1, 6)])
    return index, divergence, names


def test_impact_page_preserves_separate_potential_observed_and_unknown(impact_inputs):
    index, divergence, names = impact_inputs
    result = impact(index, [1, 1], divergence=divergence)
    first = impact_query(result, catalog=names, limit=2)
    last = impact_query(result, catalog=names, limit=2, cursor=first.next_cursor)
    assert first.schema_version == "1.0" and first.family == "impact"
    assert first.graph is result.graph and first.before is divergence.comparison.before
    assert first.after is divergence.comparison.after
    assert first.scope_status is Status.CHANGED
    assert first.scope_reason is Reason.CHILD_CHANGED
    assert first.resolution == "dataset"
    assert first.start_ids.tolist() == [1] and first.scope_start_count == 1
    assert first.start_limit == 1000 and not first.starts_truncated
    assert first.relations == result.relations and not first.include_starts
    assert first.observed_availability is first.availability is Availability.AVAILABLE
    assert first.total_count == first.scope_potential_count == 4
    assert first.scope_observed_changed_count == 1
    assert first.scope_without_observation_count == 1
    assert first.columns["artifact_id"].tolist() == [2, 3]
    assert last.columns["artifact_id"].tolist() == [4, 5]
    assert first.columns["status"].tolist() == [Status.CHANGED, Status.UNKNOWN]
    assert last.columns["status"].tolist() == [Status.SAME, Status.UNKNOWN]
    assert first.columns["flags"].tolist() == [
        ImpactFlags.POTENTIAL | ImpactFlags.OBSERVED_DOWNSTREAM_CHANGE,
        ImpactFlags.POTENTIAL,
    ]
    assert last.columns["flags"].tolist() == [
        ImpactFlags.POTENTIAL,
        ImpactFlags.POTENTIAL | ImpactFlags.WITHOUT_OBSERVATION_ROW,
    ]
    assert first.returned_count == 2 and first.truncated and first.start == 0
    assert last.start == 2 and not last.truncated and last.next_cursor is None
    assert first.names_source is names.metadata
    assert first.names_discovery_complete and first.missing_name_count == 0
    assert first.name_availability is Availability.AVAILABLE
    assert [first.names.resolve(i) for i in first.artifact_name_ids] == [
        "name-2",
        "name-3",
    ]
    assert first.columns["status"].format == "B"
    assert not hasattr(first, "divergence") and not hasattr(first, "result")
    assert all(
        view.readonly and type(view.obj) is bytes
        for view in (
            *first.columns.values(),
            first.start_ids,
            first.artifact_name_ids,
            *first.names,
        )
    )


def test_graph_only_potential_does_not_become_observed_corruption(impact_inputs):
    index, _, _ = impact_inputs
    page = impact_query(impact(index, [1]))
    assert page.availability is Availability.AVAILABLE
    assert page.observed_availability is Availability.UNAVAILABLE
    assert (
        page.before
        is page.after
        is page.scope_status
        is page.scope_reason
        is page.resolution
        is None
    )
    assert page.scope_observed_changed_count == 0
    assert page.scope_without_observation_count == page.total_count == 4
    assert page.columns["status"].tolist() == [Status.UNKNOWN] * 4
    assert page.name_availability is Availability.UNAVAILABLE
    assert page.artifact_name_ids.tolist() == [NULL_ID] * 4
    assert page.missing_name_count == 4


def test_missing_selected_names_preserve_known_impact_rows(impact_inputs, catalog):
    index, divergence, _ = impact_inputs
    names = catalog([(1, NULL_ID, "root"), (2, NULL_ID, "two")], complete=False)
    page = impact_query(impact(index, [1], divergence=divergence), catalog=names)
    assert page.availability is Availability.AVAILABLE
    assert page.name_availability is Availability.UNAVAILABLE
    assert page.missing_name_count == 3 and page.names_discovery_complete is False
    assert page.total_count == page.returned_count == 4


def test_label_budget_fails_without_partial_impact_but_keeps_scope_counts(
    impact_inputs,
):
    index, divergence, names = impact_inputs
    page = impact_query(
        impact(index, [1], divergence=divergence), catalog=names, max_label_bytes=1
    )
    assert page.availability is Availability.UNAVAILABLE
    assert page.reason is QueryReason.LABEL_BUDGET_EXCEEDED
    assert page.total_count == 4 and page.scope_observed_changed_count == 1
    assert page.returned_count == 0 and not page.names.payload
    assert (
        not page.artifact_name_ids and not page.truncated and page.next_cursor is None
    )


def test_empty_potential_is_scoped_and_root_prefix_is_bounded(impact_inputs):
    index, _, names = impact_inputs
    result = impact(index, [5, 4, 3, 2, 1], relations=[])
    page = impact_query(result, catalog=names, start_limit=2)
    assert page.total_count == page.returned_count == 0
    assert (
        page.reason is QueryReason.NO_MATCH
        and page.availability is Availability.AVAILABLE
    )
    assert page.start_ids.tolist() == [1, 2]
    assert page.scope_start_count == 5 and page.starts_truncated
    assert not page.next_cursor and page.relations == ()


def test_large_start_inventory_and_output_remain_selected(lineage_graph):
    index = LineageIndex(lineage_graph(range(1501), []))
    page = impact_query(
        impact(index, range(1501), include_starts=True), limit=2, start_limit=3
    )
    assert (
        page.total_count == page.scope_potential_count == page.scope_start_count == 1501
    )
    assert page.columns["artifact_id"].tolist() == [0, 1]
    assert page.start_ids.tolist() == [0, 1, 2] and page.starts_truncated
    assert page.include_starts and page.truncated


@pytest.mark.parametrize(
    "change",
    [
        "namespace",
        "scope",
        "snapshot",
        "version",
        "catalog",
        "budget",
        "limit",
        "start-limit",
        "columns",
        "roots",
    ],
)
def test_changed_inputs_or_bounds_reject_cursor(impact_inputs, change):
    index, divergence, names = impact_inputs
    result = impact(index, [1], divergence=divergence)
    first = impact_query(result, catalog=names, limit=1)
    selected_names, limit, budget, start_limit = names, 1, 1048576, 1000
    if change in ("namespace", "scope", "snapshot", "version"):
        field = {
            "namespace": "source_namespace",
            "scope": "scope",
            "snapshot": "snapshot_id",
            "version": "source_version",
        }[change]
        after = replace(
            divergence.comparison.after,
            **{field: "e" * 32 if change == "snapshot" else "other"},
        )
        comparison = divergence.comparison._replace(after=after)
        result = result._replace(divergence=divergence._replace(comparison=comparison))
    elif change == "catalog":
        selected_names = None
    elif change == "budget":
        budget = 1024
    elif change == "limit":
        limit = 2
    elif change == "start-limit":
        start_limit = 1
    elif change == "columns":
        result = impact(index, [1])
    else:
        result = impact(index, [1, 5], divergence=divergence, include_starts=True)
    with pytest.raises(ValueError):
        impact_query(
            result,
            catalog=selected_names,
            limit=limit,
            max_label_bytes=budget,
            start_limit=start_limit,
            cursor=first.next_cursor,
        )


@pytest.mark.parametrize(
    "changes", [{"source_namespace": "other"}, {"scope": "subset"}]
)
def test_wrong_graph_catalog_scope_rejects(impact_inputs, catalog, changes):
    index, _, _ = impact_inputs
    wrong = catalog([(1, NULL_ID, "root")], changes=changes)
    with pytest.raises(ValueError, match="graph scope"):
        impact_query(impact(index, [1]), catalog=wrong)


def test_graph_snapshot_binding_and_comparison_pinning_are_independent(
    impact_inputs, catalog
):
    index, divergence, _ = impact_inputs
    result = impact(index, [1])
    result = result._replace(graph=replace(result.graph, snapshot_id="c" * 32))
    wrong = catalog([(1, NULL_ID, "root")])
    with pytest.raises(ValueError, match="graph scope"):
        impact_query(result, catalog=wrong)
    result = impact(index, [1], divergence=divergence)
    other = catalog([(1, NULL_ID, "root")], changes={"snapshot_id": "c" * 32})
    with pytest.raises(ValueError, match="pinned comparison"):
        impact_query(result, catalog=other)


@pytest.mark.parametrize("invalid", [None, object(), {}])
def test_unvalidated_impact_input_rejects(invalid):
    with pytest.raises(TypeError, match="ImpactResult"):
        impact_query(invalid)


@pytest.mark.parametrize("bound", [0, -1, True, 100001, 1.5])
def test_invalid_start_bound_rejects(impact_inputs, bound):
    index, _, _ = impact_inputs
    with pytest.raises(ValueError, match="start_limit"):
        impact_query(impact(index, [1]), start_limit=bound)


@pytest.mark.parametrize("bound", [0, -1, True, NULL_ID + 1, 1.5])
def test_invalid_label_bound_rejects(impact_inputs, bound):
    index, _, _ = impact_inputs
    with pytest.raises(ValueError, match="max_label_bytes"):
        impact_query(impact(index, [1]), max_label_bytes=bound)
