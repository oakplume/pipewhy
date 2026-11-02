from dataclasses import replace

import pytest

from pipewhy.compare import Availability, Reason, Status, compare
from pipewhy.compare.classify import classify
from pipewhy.lineage import (
    IncidentPolicy,
    IncidentRegistry,
    LineageIndex,
    divergence_candidates,
    impact,
    incident_observations,
    rank_earliest,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.query import IntegrityMetric as M, MetricReason, integrity_query


def _metrics(page):
    columns = page.columns
    return {
        M(identifier): (value, denominator, available, MetricReason(reason))
        for identifier, value, denominator, available, reason in zip(
            columns["metric_id"],
            columns["value"],
            columns["denominator"],
            columns["available"],
            columns["reason"],
            strict=True,
        )
    }


@pytest.fixture
def mixed_comparison(observations, comparison_context, after_context):
    before = observations(
        [
            {"id": 0, "level": 0},
            {"id": 1},
            {"id": 2},
            {"id": 4},
            {"id": 5},
            {"id": 6},
            {"id": 7, "parent": 0},
        ],
        context=replace(comparison_context, resolution="record"),
    )
    after = observations(
        [
            {"id": 0, "level": 0},
            {"id": 1},
            {"id": 2, "value": 43},
            {"id": 3},
            {"id": 5, "status": 2},
            {"id": 6, "level": 2},
            {"id": 7},
        ],
        context=replace(after_context, resolution="record"),
    )
    return classify(before, after)


def test_status_totals_and_content_denominators_reconcile_independent_truth(
    mixed_comparison,
):
    page = integrity_query(mixed_comparison)
    metrics = _metrics(page)
    assert page.schema_version == "1.0" and page.family == "integrity"
    assert (
        page.before is mixed_comparison.before and page.after is mixed_comparison.after
    )
    assert (
        page.scope_status is Status.CHANGED
        and page.scope_reason is Reason.CHILD_CHANGED
    )
    assert page.resolution == "record" and page.comparison_scope_row_count == 8
    assert [metrics[M(i)][0] for i in range(6)] == [1, 2, 1, 1, 2, 1]
    assert sum(metrics[M(i)][0] for i in range(6)) == 8
    assert all(metrics[M(i)][1:] == (8, 1, MetricReason.NONE) for i in range(6))
    assert metrics[M.CONTENT_COMPARABLE] == (2, 8, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_SAME] == (1, 2, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_CHANGED] == (1, 2, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_UNTESTED] == (6, 8, 1, MetricReason.NONE)
    assert page.total_count == page.returned_count == 15
    assert page.metric_names == tuple(metric.name for metric in M)
    assert (
        page.metric_units
        == ("artifact",) * 10 + ("episode", "observation") + ("artifact",) * 3
    )
    assert page.availability is Availability.AVAILABLE and page.next_cursor is None
    assert page.registry_id is page.registry_policy is None
    assert page.impact_graph is None and not page.impact_start_ids
    assert not page.impact_starts_truncated and page.impact_scope_start_count == 0
    assert (
        page.registry_scope_episode_count
        is page.registry_scope_observation_count
        is None
    )
    assert not hasattr(page, "result") and not hasattr(page, "registry")
    assert not hasattr(page.columns, "__setitem__")
    assert all(
        view.readonly and type(view.obj) is bytes
        for view in (*page.columns.values(), page.impact_start_ids)
    )


def test_missing_optional_sources_are_unavailable_metrics_not_known_zero(
    mixed_comparison,
):
    metrics = _metrics(integrity_query(mixed_comparison))
    for metric in (
        M.INCIDENT_EPISODES,
        M.INCIDENT_OBSERVATIONS,
        M.POTENTIAL_IMPACT,
        M.OBSERVED_IMPACT,
        M.IMPACT_WITHOUT_OBSERVATION,
    ):
        assert metrics[metric] == (0, NULL_ID, 0, MetricReason.SOURCE_NOT_SUPPLIED)


def test_container_same_and_derived_change_are_not_tested_content(
    observations, after_context
):
    before = observations([{"id": 0, "level": 0}, {"id": 1, "parent": 0}])
    same = observations(
        [{"id": 0, "level": 0}, {"id": 1, "parent": 0}], context=after_context
    )
    changed = observations(
        [{"id": 0, "level": 0}, {"id": 1, "parent": 0, "value": 43}],
        context=after_context,
    )
    same_metrics = _metrics(integrity_query(compare(before, same)))
    changed_metrics = _metrics(integrity_query(compare(before, changed)))
    assert same_metrics[M.SAME][0] == 2 and same_metrics[M.CONTENT_SAME][0] == 1
    assert (
        changed_metrics[M.CHANGED][0] == 2
        and changed_metrics[M.CONTENT_CHANGED][0] == 1
    )
    assert (
        same_metrics[M.CONTENT_UNTESTED][0]
        == changed_metrics[M.CONTENT_UNTESTED][0]
        == 1
    )


def test_empty_and_incomparable_scopes_never_produce_tested_content(
    observations, after_context
):
    empty = classify(observations([]), observations([], context=after_context))
    metrics = _metrics(integrity_query(empty))
    assert metrics[M.CONTENT_COMPARABLE] == (0, 0, 1, MetricReason.NONE)
    incompatible = classify(
        observations([{"id": 1}]),
        observations(
            [{"id": 1}],
            context=replace(
                after_context,
                fingerprint=replace(
                    after_context.fingerprint, profile_id=Profile.LOGICAL.identity
                ),
            ),
        ),
    )
    page = integrity_query(incompatible)
    metrics = _metrics(page)
    assert page.scope_status is Status.INCOMPARABLE
    assert metrics[M.INCOMPARABLE] == (1, 1, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_COMPARABLE] == (0, 1, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_UNTESTED] == (1, 1, 1, MetricReason.NONE)


def test_registry_counts_qualify_pair_scope_policy_ids_and_deduplicate(
    incident_source, timed_candidates, after_context
):
    source = incident_source(1)
    divergence = source.ranking.divergence
    other_graph = divergence._replace(
        graph=replace(divergence.graph, source_version="declarations-v2")
    )
    other_evidence = incident_observations(
        rank_earliest(other_graph, source.ranking.windows), source.policy
    )
    unrepresented, windows = timed_candidates(
        [(0, 0, 0, 1), (0, 0, 0, 1)], context=divergence.comparison.after
    )
    extras = [
        source,
        source,
        other_evidence,
        incident_source(1, context=replace(after_context, source_namespace="other")),
        incident_source(1, context=replace(after_context, scope="subset")),
        incident_source(
            1,
            context=replace(
                after_context,
                fingerprint=replace(
                    after_context.fingerprint, profile_id=Profile.LOGICAL.identity
                ),
            ),
        ),
        incident_source(2),
        incident_observations(rank_earliest(unrepresented, windows), source.policy),
    ]
    registry = IncidentRegistry("d" * 32, source.policy)
    for selected in extras:
        registry = registry.register(selected).registry
    page = integrity_query(divergence.comparison, registry=registry)
    metrics = _metrics(page)
    assert page.registry_id == "d" * 32 and page.registry_policy is source.policy
    assert page.registry_scope_episode_count == 5
    assert page.registry_scope_observation_count == 7
    assert metrics[M.INCIDENT_EPISODES] == (1, NULL_ID, 1, MetricReason.NONE)
    assert metrics[M.INCIDENT_OBSERVATIONS] == (2, NULL_ID, 1, MetricReason.NONE)
    assert metrics[M.CONTENT_CHANGED] == (1, 1, 1, MetricReason.NONE)
    resumed = (
        IncidentRegistry.from_arrays(registry.export_arrays()).register(source).registry
    )
    assert _metrics(integrity_query(divergence.comparison, registry=resumed)) == metrics


def test_empty_registry_is_available_empty_with_its_policy(mixed_comparison):
    registry = IncidentRegistry("d" * 32, IncidentPolicy(10, "capture-clock"))
    metrics = _metrics(integrity_query(mixed_comparison, registry=registry))
    assert (
        metrics[M.INCIDENT_EPISODES]
        == metrics[M.INCIDENT_OBSERVATIONS]
        == (0, NULL_ID, 1, MetricReason.NONE)
    )


def test_impact_counts_remain_distinct_and_missing_observations_explicit(
    lineage_graph, observations, after_context
):
    index = LineageIndex(
        lineage_graph([1, 2, 3], [(0, 1, 2, 0, 0, NULL_ID), (1, 2, 3, 0, 0, NULL_ID)])
    )
    divergence = divergence_candidates(
        index,
        observations([{"id": 1}, {"id": 2}]),
        observations([{"id": 1}, {"id": 2, "value": 43}], context=after_context),
    )
    potential = impact(index, [1])
    unknown = integrity_query(divergence.comparison, impact_result=potential)
    metrics = _metrics(unknown)
    assert metrics[M.POTENTIAL_IMPACT] == (2, NULL_ID, 1, MetricReason.NONE)
    assert metrics[M.OBSERVED_IMPACT] == (
        0,
        NULL_ID,
        0,
        MetricReason.OBSERVATIONS_NOT_SUPPLIED,
    )
    assert metrics[M.IMPACT_WITHOUT_OBSERVATION][0] == 2
    selected = impact(index, [1, 2], divergence=divergence, include_starts=True)
    page = integrity_query(divergence.comparison, impact_result=selected, start_limit=1)
    metrics = _metrics(page)
    assert metrics[M.POTENTIAL_IMPACT][0] == 3
    assert metrics[M.OBSERVED_IMPACT] == (1, NULL_ID, 1, MetricReason.NONE)
    assert metrics[M.IMPACT_WITHOUT_OBSERVATION][0] == 1
    assert page.impact_graph is index.graph.context
    assert page.impact_start_ids.tolist() == [1] and page.impact_scope_start_count == 2
    assert page.impact_starts_truncated and page.impact_include_starts
    assert page.impact_relations == selected.relations


def test_metric_pagination_never_recounts_only_the_displayed_prefix(mixed_comparison):
    expected = integrity_query(mixed_comparison)
    page = integrity_query(mixed_comparison, limit=4)
    collected = {name: [] for name in page.columns}
    while True:
        assert page.total_count == 15 and page.comparison_scope_row_count == 8
        for name, values in page.columns.items():
            collected[name].extend(values)
        if page.next_cursor is None:
            break
        assert page.returned_count == 4 and page.truncated
        page = integrity_query(mixed_comparison, limit=4, cursor=page.next_cursor)
    assert page.start == 12 and page.returned_count == 3 and not page.truncated
    assert collected == {
        name: list(values) for name, values in expected.columns.items()
    }


@pytest.mark.parametrize(
    "changes",
    [{"source_namespace": "other"}, {"scope": "other"}, {"snapshot_id": "c" * 32}],
)
def test_impact_graph_must_bind_comparison_scope(
    mixed_comparison, lineage_graph, changes
):
    result = impact(LineageIndex(lineage_graph([1], [])), [1])
    result = result._replace(graph=replace(result.graph, **changes))
    with pytest.raises(ValueError, match="comparison scope/content"):
        integrity_query(mixed_comparison, impact_result=result)


def test_impact_observations_must_bind_exact_comparison_content(
    incident_source, lineage_graph
):
    source = incident_source(1)
    index = LineageIndex(lineage_graph([0], []))
    selected = impact(index, [0], divergence=source.ranking.divergence)
    result = source.ranking.divergence.comparison._replace(overall=Status.UNKNOWN)
    with pytest.raises(ValueError, match="comparison scope/content"):
        integrity_query(result, impact_result=selected)


@pytest.mark.parametrize(
    "change", ["comparison", "registry", "impact", "limit", "roots-bound"]
)
def test_stale_metric_cursor_rejects(mixed_comparison, lineage_graph, change):
    first = integrity_query(mixed_comparison, limit=2)
    result, registry, selected, limit, start_limit = (
        mixed_comparison,
        None,
        None,
        2,
        1000,
    )
    if change == "comparison":
        result = result._replace(overall=Status.UNKNOWN)
    elif change == "registry":
        registry = IncidentRegistry("d" * 32, IncidentPolicy(10, "capture-clock"))
    elif change == "impact":
        selected = impact(LineageIndex(lineage_graph([1], [])), [1])
    elif change == "limit":
        limit = 3
    else:
        start_limit = 1
    with pytest.raises(ValueError, match="stale query"):
        integrity_query(
            result,
            registry=registry,
            impact_result=selected,
            limit=limit,
            start_limit=start_limit,
            cursor=first.next_cursor,
        )


@pytest.mark.parametrize("invalid", [None, object(), {}])
def test_invalid_comparison_rejects(invalid):
    with pytest.raises(TypeError, match="ComparisonResult"):
        integrity_query(invalid)


@pytest.mark.parametrize("invalid", [object(), {}])
def test_invalid_optional_sources_reject(mixed_comparison, invalid):
    with pytest.raises(TypeError, match="IncidentRegistry"):
        integrity_query(mixed_comparison, registry=invalid)
    with pytest.raises(TypeError, match="ImpactResult"):
        integrity_query(mixed_comparison, impact_result=invalid)


@pytest.mark.parametrize("invalid", [0, -1, True, 100001, 1.5])
def test_invalid_root_bound_rejects(mixed_comparison, invalid):
    with pytest.raises(ValueError, match="start_limit"):
        integrity_query(mixed_comparison, start_limit=invalid)
