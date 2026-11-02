from dataclasses import replace

import pytest

from pipewhy.compare import Reason, Status
from pipewhy.lineage import (
    CandidateFlags,
    CheckStatus,
    Endpoint,
    Evidence,
    EvidenceKind,
    LineageIndex,
    check_copy,
    divergence_candidates,
)
from pipewhy.model.tables import NULL_ID

EVIDENCE = Evidence(0, EvidenceKind.DECLARED, "fixture", "declarations-v1", True)
EDGES = [(9, 1, 2, 0, 0, NULL_ID), (4, 2, 3, 0, 0, NULL_ID)]


@pytest.fixture
def divergence_inputs(lineage_graph, observations, after_context):
    def build(*, before_rows=None, after_rows=None, identifiers=None, edges=None):
        index = LineageIndex(
            lineage_graph(
                [3, 1, 2] if identifiers is None else identifiers,
                EDGES if edges is None else edges,
            )
        )
        before = observations(
            [{"id": 1}, {"id": 2}, {"id": 3}] if before_rows is None else before_rows
        )
        after = observations(
            (
                [{"id": 3}, {"id": 2, "value": 43}, {"id": 1}]
                if after_rows is None
                else after_rows
            ),
            context=after_context,
        )
        return index, before, after

    return build


def test_changed_target_and_source_roles_link_to_distinct_checks(divergence_inputs):
    index, before, after = divergence_inputs()
    checks = tuple(
        check_copy(index.graph, after, edge, evidence=EVIDENCE) for edge in (4, 9)
    )
    result = divergence_candidates(index, before, after, checks=iter(checks))
    columns = result.candidates
    assert result.graph is index.graph.context and result.checks == checks
    assert result.comparison.before is before.context
    assert result.comparison.after is after.context
    assert columns["artifact_id"].tolist() == [2]
    assert columns["comparison_index"].tolist() == [1]
    assert columns["incoming_edge_count"].tolist() == [1]
    assert columns["incoming_check_count"].tolist() == [1]
    assert columns["incoming_failed_count"].tolist() == [1]
    assert columns["outgoing_failed_count"].tolist() == [1]
    assert columns["flags"].tolist() == [
        CandidateFlags.INCOMING_FAILED | CandidateFlags.OUTGOING_FAILED
    ]
    assert result.supports["candidate_index"].tolist() == [0, 0]
    assert result.supports["check_index"].tolist() == [0, 1]
    assert result.supports["endpoint"].tolist() == [Endpoint.SOURCE, Endpoint.TARGET]
    assert result.comparison.columns["before_observation_id"][1] == 101
    assert result.comparison.columns["after_observation_id"][1] == 101
    for mapping in (columns, result.supports):
        assert not hasattr(mapping, "__setitem__")
        for values in mapping.values():
            assert values.readonly and values.format == "Q"
            with pytest.raises(TypeError):
                values[0] = 0


@pytest.mark.parametrize(
    "evidence",
    [None, replace(EVIDENCE, complete=False, diagnostics=("MISSING_PROVENANCE",))],
)
def test_unknown_check_keeps_changed_candidate_and_raw_difference(
    divergence_inputs, evidence
):
    index, before, after = divergence_inputs()
    check = check_copy(index.graph, after, 9, evidence=evidence)
    result = divergence_candidates(index, before, after, checks=[check])
    assert result.candidates["artifact_id"].tolist() == [2]
    assert result.candidates["flags"].tolist() == [CandidateFlags.INCOMING_UNKNOWN]
    assert result.candidates["incoming_failed_count"].tolist() == [0]
    assert result.checks[0].content_status is Status.CHANGED
    assert result.checks[0].status is CheckStatus.UNKNOWN


def test_matching_copy_does_not_remove_real_historical_changes(divergence_inputs):
    index, before, after = divergence_inputs(
        after_rows=[{"id": 1, "value": 43}, {"id": 2, "value": 43}, {"id": 3}]
    )
    check = check_copy(index.graph, after, 9, evidence=EVIDENCE)
    result = divergence_candidates(index, before, after, checks=[check])
    assert result.candidates["artifact_id"].tolist() == [1, 2]
    assert result.candidates["flags"].tolist() == [
        CandidateFlags.NO_INCOMING_CHECK,
        CandidateFlags.INCOMING_PASSED,
    ]
    assert check.status is CheckStatus.PASS
    assert result.supports["endpoint"].tolist() == [Endpoint.SOURCE, Endpoint.TARGET]


def test_unknown_source_read_and_incomparable_relation_are_visible(divergence_inputs):
    index, before, after = divergence_inputs(
        after_rows=[{"id": 1, "status": 2}, {"id": 2, "value": 43}],
        edges=[(9, 1, 2, 2, 0, NULL_ID)],
    )
    check = check_copy(index.graph, after, 9, evidence=EVIDENCE)
    result = divergence_candidates(index, before, after, checks=[check])
    assert result.candidates["flags"].tolist() == [CandidateFlags.INCOMING_INCOMPARABLE]
    assert result.comparison.columns["reason"][0] == Reason.READ_ERROR
    assert result.checks[0].content_status is Status.UNKNOWN


def test_unchecked_incoming_and_unrepresented_graph_nodes_stay_candidates(
    divergence_inputs,
):
    index, before, after = divergence_inputs(identifiers=[1, 3], edges=[])
    result = divergence_candidates(index, before, after)
    assert result.candidates["artifact_id"].tolist() == [2]
    assert result.candidates["flags"].tolist() == [
        CandidateFlags.OUTSIDE_GRAPH | CandidateFlags.NO_INCOMING_CHECK
    ]
    index, before, after = divergence_inputs()
    result = divergence_candidates(index, before, after)
    assert result.candidates["flags"].tolist() == [
        CandidateFlags.NO_INCOMING_CHECK | CandidateFlags.UNCHECKED_INCOMING
    ]


def test_partial_graph_coverage_is_independent_of_local_content_evidence(
    divergence_inputs, lineage_graph
):
    index, before, after = divergence_inputs()
    partial = LineageIndex(
        lineage_graph(
            [1, 2, 3],
            EDGES,
            context=replace(
                index.graph.context,
                coverage="PARTIAL",
                failures=("BRANCH_UNAVAILABLE",),
            ),
        )
    )
    result = divergence_candidates(partial, before, after)
    assert result.graph.failures == ("BRANCH_UNAVAILABLE",)
    assert result.candidates["flags"][0] & CandidateFlags.GRAPH_INCOMPLETE


@pytest.mark.parametrize(
    "after_rows,reason",
    [
        ([{"id": 1, "parent": 2}, {"id": 2}], Reason.PARENT_CHANGED),
        ([{"id": 2}], Reason.PRESENCE_REMOVED),
        ([{"id": 1, "status": 2}, {"id": 2}], Reason.READ_ERROR),
        ([{"id": 1, "complete": 0}, {"id": 2}], Reason.PARTIAL_READ),
        ([{"id": 1, "level": 0}, {"id": 2}], Reason.LEVEL_CHANGED),
    ],
)
def test_structural_presence_and_uncertain_facts_are_not_content_candidates(
    divergence_inputs, after_rows, reason
):
    index, before, after = divergence_inputs(
        before_rows=[{"id": 1}, {"id": 2}], after_rows=after_rows
    )
    result = divergence_candidates(index, before, after)
    assert result.candidates["artifact_id"].tolist() == []
    assert result.comparison.columns["reason"][0] == reason


def test_added_and_container_derived_changes_are_not_candidates(divergence_inputs):
    rows = [{"id": 0, "level": 0}, {"id": 1, "parent": 0}]
    index, before, after = divergence_inputs(
        before_rows=rows,
        after_rows=[rows[0], {"id": 1, "parent": 0, "value": 43}, {"id": 2}],
    )
    result = divergence_candidates(index, before, after)
    assert result.candidates["artifact_id"].tolist() == [1]
    assert result.comparison.columns["reason"].tolist() == [
        Reason.NOT_CAPTURED,
        Reason.VALUE_CHANGED,
        Reason.PRESENCE_ADDED,
    ]


def test_empty_unknown_and_incompatible_comparisons_remain_distinct(
    divergence_inputs, observations
):
    index, before, after = divergence_inputs(
        before_rows=[], after_rows=[], identifiers=[], edges=[]
    )
    result = divergence_candidates(index, before, after)
    assert result.comparison.overall is Status.SAME
    unknown = observations([], context=replace(after.context, discovery_complete=False))
    assert (
        divergence_candidates(index, before, unknown).comparison.overall
        is Status.UNKNOWN
    )
    foreign = observations([], context=replace(before.context, scope="other"))
    assert (
        divergence_candidates(index, foreign, after).comparison.overall
        is Status.INCOMPARABLE
    )
    assert all(len(values) == 0 for values in result.candidates.values())


@pytest.mark.parametrize(
    "context_change",
    [{"source_namespace": "foreign"}, {"scope": "other"}, {"snapshot_id": "f" * 32}],
)
def test_graph_must_bind_after_scope_and_optional_snapshot(
    divergence_inputs, lineage_graph, context_change
):
    index, before, after = divergence_inputs()
    index = LineageIndex(
        lineage_graph(
            [1, 2, 3], EDGES, context=replace(index.graph.context, **context_change)
        )
    )
    with pytest.raises(ValueError, match="scope/snapshot"):
        divergence_candidates(index, before, after)


@pytest.mark.parametrize("which", [0, 1, 2])
def test_wrong_input_views_fail(divergence_inputs, which):
    arguments = list(divergence_inputs())
    arguments[which] = object()
    with pytest.raises(TypeError, match="validated observations"):
        divergence_candidates(*arguments)


@pytest.mark.parametrize(
    "change,match",
    [
        ({"edge_id": NULL_ID}, "Checked edge"),
        ({"edge_id": 99}, "outside this graph"),
        ({"source_id": 3}, "references differ"),
        ({"target_id": 3}, "references differ"),
        ({"evidence_id": 7}, "references differ"),
        ({"transform_id": 0}, "references differ"),
        ({"source_observation_id": 7}, "observations differ"),
        ({"target_observation_id": 7}, "observations differ"),
        ({"source_observed_at_ns": 7}, "observations differ"),
        ({"target_observed_at_ns": 7}, "observations differ"),
        ({"status": 1}, "CheckStatus"),
    ],
)
def test_stale_or_rebound_checks_are_rejected(divergence_inputs, change, match):
    index, before, after = divergence_inputs()
    check = check_copy(index.graph, after, 9, evidence=EVIDENCE)._replace(**change)
    with pytest.raises(ValueError, match=match):
        divergence_candidates(index, before, after, checks=[check])


@pytest.mark.parametrize("binding", ["graph", "data"])
def test_checks_from_other_contexts_are_rejected(divergence_inputs, binding):
    index, before, after = divergence_inputs()
    check = check_copy(index.graph, after, 9, evidence=EVIDENCE)
    check = check._replace(
        **{binding: replace(getattr(check, binding), source_version="other")}
    )
    with pytest.raises(ValueError, match="this graph and after snapshot"):
        divergence_candidates(index, before, after, checks=[check])


def test_duplicate_or_wrong_check_objects_are_not_silently_counted(divergence_inputs):
    index, before, after = divergence_inputs()
    check = check_copy(index.graph, after, 9, evidence=EVIDENCE)
    with pytest.raises(ValueError, match="at most one"):
        divergence_candidates(index, before, after, checks=[check, check])


@pytest.mark.parametrize("invalid", [object(), None, {}])
def test_wrong_check_objects_fail(divergence_inputs, invalid):
    index, before, after = divergence_inputs()
    with pytest.raises(TypeError, match="selected EdgeCheck"):
        divergence_candidates(index, before, after, checks=[invalid])


def test_uncaptured_or_absent_endpoint_links_use_explicit_sentinels(divergence_inputs):
    for rows in (
        [{"id": 2, "value": 43}],
        [{"id": 1, "status": 0}, {"id": 2, "value": 43}],
    ):
        index, before, after = divergence_inputs(after_rows=rows)
        check = check_copy(index.graph, after, 9)
        result = divergence_candidates(index, before, after, checks=[check])
        assert result.checks[0].source_observation_id == NULL_ID
        assert result.checks[0].source_observed_at_ns == 0
        assert result.candidates["flags"].tolist() == [CandidateFlags.INCOMING_UNKNOWN]


def test_self_and_parallel_edges_preserve_links_without_duplicate_candidates(
    divergence_inputs,
):
    edges = [
        (9, 2, 2, 0, 0, NULL_ID),
        (4, 1, 2, 0, 0, NULL_ID),
        (7, 1, 2, 0, 0, NULL_ID),
    ]
    index, before, after = divergence_inputs(edges=edges)
    checks = [
        check_copy(index.graph, after, edge, evidence=EVIDENCE) for edge in (9, 4, 7)
    ]
    result = divergence_candidates(index, before, after, checks=checks)
    assert result.candidates["artifact_id"].tolist() == [2]
    assert result.candidates["incoming_edge_count"].tolist() == [3]
    assert result.candidates["incoming_check_count"].tolist() == [3]
    assert result.candidates["incoming_failed_count"].tolist() == [2]
    assert result.supports["endpoint"].tolist() == [
        Endpoint.SOURCE,
        Endpoint.TARGET,
        Endpoint.TARGET,
        Endpoint.TARGET,
    ]
