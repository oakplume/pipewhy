from array import array
from dataclasses import replace

import pytest

from pipewhy.compare import Availability, Reason, Status
from pipewhy.lineage import (
    CandidateFlags,
    CheckStatus,
    Endpoint,
    Evidence,
    EvidenceKind,
    IncidentPolicy,
    IncidentRegistry,
    LineageIndex,
    RankingStatus,
    check_copy,
    divergence_candidates,
    incident_observations,
    rank_earliest,
)
from pipewhy.compare.results import freeze_columns
from pipewhy.model.tables import NULL_ID
from pipewhy.query import IncidentFilter, QueryReason, incident_query

POLICY = IncidentPolicy(10, "capture-clock")


@pytest.fixture
def checked_source(lineage_graph, observations, after_context):
    index = LineageIndex(
        lineage_graph([1, 2, 3], [(9, 1, 2, 0, 0, NULL_ID), (4, 2, 3, 0, 0, NULL_ID)])
    )
    before = observations([{"id": 1}, {"id": 2}, {"id": 3}])
    after = observations(
        [{"id": 1}, {"id": 2, "value": 43}, {"id": 3}], context=after_context
    )
    checks = tuple(
        check_copy(
            index.graph,
            after,
            edge,
            evidence=Evidence(
                0, EvidenceKind.DECLARED, "fixture", "declarations-v1", True
            ),
        )
        for edge in (9, 4)
    )
    divergence = divergence_candidates(index, before, after, checks=checks)
    return incident_observations(rank_earliest(divergence), POLICY)


def _register(*sources):
    registry = IncidentRegistry("d" * 32, POLICY)
    for source in sources:
        registry = registry.register(source).registry
    return registry


def test_selected_analysis_retains_actual_divergence_checks_and_qualifiers(
    checked_source,
):
    page = incident_query(_register(checked_source), sources=(checked_source,))
    assert page.analysis_availability is Availability.AVAILABLE
    assert page.analysis_reason is QueryReason.NONE
    assert len(page.analysis.items) == 1
    selected = page.analysis.items[0]
    divergence = checked_source.ranking.divergence
    assert selected.graph is divergence.graph
    assert selected.before is divergence.comparison.before
    assert selected.after is divergence.comparison.after
    assert selected.scope_status is Status.CHANGED
    assert selected.scope_reason is Reason.CHILD_CHANGED
    assert selected.resolution == "dataset" and selected.observation_index == 0
    assert selected.candidate["artifact_id"].tolist() == [2]
    assert selected.candidate["flags"].tolist() == [
        CandidateFlags.INCOMING_FAILED | CandidateFlags.OUTGOING_FAILED
    ]
    assert selected.comparison["status"].tolist() == [Status.CHANGED]
    assert selected.comparison["reason"].tolist() == [Reason.VALUE_CHANGED]
    assert selected.comparison["before_observation_id"].tolist() == [101]
    assert selected.comparison["after_observation_id"].tolist() == [101]
    assert selected.comparison["status"].format == "B"
    assert selected.timing["time_valid"].tolist() == [0]
    assert selected.clock_domain is None
    assert selected.ranking_status is RankingStatus.UNKNOWN
    assert selected.scope_candidate_count == selected.scope_earliest_count == 1
    assert selected.supports["endpoint"].tolist() == [Endpoint.SOURCE, Endpoint.TARGET]
    assert [check.edge_id for check in selected.checks] == [4, 9]
    assert all(check.status is CheckStatus.FAIL for check in selected.checks)
    for check in selected.checks:
        assert check.evidence is not None
        assert check.evidence.kind is EvidenceKind.DECLARED
        assert not check.evidence.timing_known
    assert not page.analysis.missing_observation_indices
    assert page.analysis.support_count == page.analysis.support_total_count == 2
    assert not selected.supports_truncated and not page.analysis.supports_truncated
    assert not hasattr(selected, "divergence")
    for columns in (
        selected.candidate,
        selected.comparison,
        selected.timing,
        selected.supports,
    ):
        assert not hasattr(columns, "__setitem__")
        assert all(
            values.readonly and type(values.obj) is bytes for values in columns.values()
        )


def test_support_budget_is_global_and_preserves_exact_totals(
    checked_source, after_context
):
    divergence = checked_source.ranking.divergence
    comparison = divergence.comparison._replace(
        after=replace(after_context, snapshot_id="c" * 32)
    )
    # Regenerate checks with the new captured snapshot identity, keeping real statuses.
    changed = divergence._replace(
        comparison=comparison,
        checks=tuple(
            check._replace(data=comparison.after) for check in divergence.checks
        ),
    )
    second = incident_observations(rank_earliest(changed), POLICY)
    page = incident_query(
        _register(checked_source, second),
        sources=(second, checked_source),
        support_limit=1,
    )
    assert page.analysis_availability is Availability.AVAILABLE
    assert len(page.analysis.items) == 2
    assert page.analysis.support_count == 1 and page.analysis.support_total_count == 4
    assert [len(item.checks) for item in page.analysis.items] == [1, 0]
    assert [item.support_total_count for item in page.analysis.items] == [2, 2]
    assert all(item.supports_truncated for item in page.analysis.items)
    assert page.analysis.items[0].checks[0].edge_id == 4


def test_analysis_selection_uses_full_keys_not_source_local_ids(incident_source):
    first, second = incident_source(1, 0), incident_source(2, 5)
    registry = _register(first, second)
    page = incident_query(registry, sources=(second,))
    assert page.analysis_availability is Availability.UNAVAILABLE
    assert page.analysis.missing_observation_indices.tolist() == [0]
    assert [item.observation_index for item in page.analysis.items] == [1]
    assert page.analysis.items[0].after.snapshot_id == f"{2:032x}"
    assert page.analysis.items[0].clock_domain == "capture-clock"
    assert page.analysis.items[0].ranking_status is RankingStatus.UNIQUE_EARLIEST
    assert page.analysis.items[0].timing["started_at_ns"].tolist() == [5]
    observations = incident_query(
        registry, view="observations", limit=1, sources=(first, second)
    )
    last = incident_query(
        registry,
        view="observations",
        limit=1,
        sources=(second, first),
        cursor=observations.next_cursor,
    )
    assert last.analysis.items[0].observation_index == 1
    assert last.analysis_availability is Availability.AVAILABLE
    assert last.analysis.support_total_count == 0


def test_empty_selected_scope_is_available_with_explicit_analysis_inputs(
    incident_source,
):
    source = incident_source(1)
    page = incident_query(
        _register(source), IncidentFilter(incident_id=99), sources=(source,)
    )
    assert (
        page.total_count == 0 and page.analysis_availability is Availability.AVAILABLE
    )
    assert not page.analysis.items and not page.analysis.missing_observation_indices


def test_large_analysis_input_exposes_only_bounded_selected_rows(timed_candidates):
    divergence, windows = timed_candidates([(i, i, 0, 1) for i in range(1501)])
    source = incident_observations(rank_earliest(divergence, windows), POLICY)
    page = incident_query(_register(source), sources=(source,), limit=3, event_limit=2)
    assert page.total_count == page.scope_episode_count == 1501
    assert page.scope_observation_count == 1501
    assert page.returned_count == 3 and page.truncated
    assert page.event_total_count == 3 and page.events_truncated
    assert len(page.events["observation_index"]) == len(page.analysis.items) == 2
    assert page.analysis_availability is Availability.AVAILABLE
    for item in page.analysis.items:
        assert item.scope_candidate_count == 1501 and item.scope_earliest_count == 1
        assert all(len(values) == 1 for values in item.candidate.values())
        assert all(len(values) == 1 for values in item.comparison.values())
        assert all(len(values) == 1 for values in item.timing.values())
        assert not hasattr(item, "ranking") and not hasattr(item, "divergence")


def test_key_budget_failure_does_not_leak_analysis(checked_source):
    page = incident_query(
        _register(checked_source), sources=(checked_source,), max_key_bytes=1
    )
    assert page.analysis_availability is Availability.UNAVAILABLE
    assert page.analysis_reason is QueryReason.KEY_BUDGET_EXCEEDED
    assert not page.analysis.items and not page.analysis.missing_observation_indices


def test_same_observation_with_conflicting_captured_time_is_rejected(incident_source):
    registered, conflicting = incident_source(1, 0), incident_source(1, 1)
    with pytest.raises(ValueError, match="timing conflicts"):
        incident_query(_register(registered), sources=(conflicting,))


def test_unknown_clock_remains_unknown_with_known_interval(incident_source):
    source = incident_source(1, 2, 3, clock=None)
    page = incident_query(_register(source), sources=(source,))
    item = page.analysis.items[0]
    assert item.clock_domain is None
    assert item.timing["time_valid"].tolist() == [1]
    assert item.timing["started_at_ns"].tolist() == [2]
    assert item.ranking_status is RankingStatus.UNKNOWN


def test_tampered_dictionary_cannot_bind_legitimate_analysis(incident_source):
    source = incident_source(1)
    other = incident_source(2)
    altered = source._replace(keys=other.keys)
    with pytest.raises(ValueError, match="references differ"):
        incident_query(_register(), sources=(altered,))


@pytest.mark.parametrize("sources", [[], (object(),), None])
def test_invalid_source_container_is_rejected(sources):
    with pytest.raises(TypeError, match="IncidentObservations tuple"):
        incident_query(_register(), sources=sources)


def test_duplicate_observation_sources_reject_ambiguous_explanations(incident_source):
    source = incident_source(1)
    with pytest.raises(ValueError, match="duplicate observation"):
        incident_query(_register(source), sources=(source, source))


def test_source_policy_must_match_registry(incident_source):
    source = incident_source(1, policy=IncidentPolicy(11, "capture-clock"))
    with pytest.raises(ValueError, match="policy differs"):
        incident_query(_register(), sources=(source,))


def test_tampered_key_to_ranking_binding_rejects(incident_source):
    source = incident_source(1)
    columns = {name: array("Q", values) for name, values in source.columns.items()}
    columns["candidate_index"][0] = 7
    source = source._replace(columns=freeze_columns(columns))
    with pytest.raises(ValueError, match="references differ"):
        incident_query(_register(), sources=(source,))


@pytest.mark.parametrize("limit", [0, -1, 100001, True, 1.5])
def test_invalid_support_bound_rejects(limit):
    with pytest.raises(ValueError, match="support_limit"):
        incident_query(_register(), support_limit=limit)


def test_analysis_inputs_and_budget_bind_cursor(incident_source):
    first, second = incident_source(1), incident_source(2, 10)
    registry = _register(first, second)
    page = incident_query(registry, limit=1, sources=(first, second))
    with pytest.raises(ValueError, match="stale query"):
        incident_query(registry, limit=1, sources=(first,), cursor=page.next_cursor)
    with pytest.raises(ValueError, match="stale query"):
        incident_query(
            registry,
            limit=1,
            sources=(first, second),
            support_limit=1,
            cursor=page.next_cursor,
        )


def test_evidence_payload_change_binds_cursor_even_when_identity_keys_match(
    checked_source, incident_source
):
    other = incident_source(2, 10)
    registry = _register(checked_source, other)
    page = incident_query(registry, limit=1, sources=(checked_source, other))
    divergence = checked_source.ranking.divergence
    changed = divergence._replace(
        checks=tuple(check._replace(evidence=None) for check in divergence.checks)
    )
    source = incident_observations(rank_earliest(changed), POLICY)
    assert source.keys == checked_source.keys
    with pytest.raises(ValueError, match="stale query"):
        incident_query(
            registry, limit=1, sources=(source, other), cursor=page.next_cursor
        )
