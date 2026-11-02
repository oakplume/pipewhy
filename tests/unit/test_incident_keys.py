from dataclasses import replace
from hashlib import sha256
import json

import pytest

from pipewhy.fingerprint.records import Mode
from pipewhy.lineage import (
    Evidence,
    EvidenceKind,
    IncidentPolicy,
    LineageIndex,
    check_copy,
    divergence_candidates,
    incident_observations,
    rank_earliest,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile

POLICY = IncidentPolicy(10, "capture-clock")


def _key(result, name, row=0):
    return result.resolve_key(result.columns[name][row])


def test_full_canonical_keys_retain_context_and_exact_observation_references(
    timed_candidates,
):
    divergence, windows = timed_candidates([(0, 0, 0, 1)])
    ranking = rank_earliest(divergence, windows)
    result = incident_observations(ranking, POLICY)
    context = divergence.comparison.after
    group = [
        "anchored-window-v1",
        "10",
        "capture-clock",
        "fixture",
        "all",
        "0",
        "DIRECT_CONTENT_CHANGE",
        context.algorithm_id,
        context.fingerprint.profile_id,
        context.fingerprint.schema_id,
        "multiset",
    ]
    expected_group = json.dumps(group, ensure_ascii=False, separators=(",", ":"))
    assert _key(result, "group_key_id") == expected_group
    assert json.loads(_key(result, "observation_key_id")) == [
        "observed-divergence-v1",
        expected_group,
        "a" * 32,
        "b" * 32,
        "100",
        "100",
        "declarations-v1",
        [],
    ]
    assert json.loads(_key(result, "timing_key_id")) == [
        "observation-window-v1",
        1,
        "capture-clock",
        "0",
        "0",
    ]
    assert result.ranking is ranking and result.policy is POLICY
    assert result.columns["candidate_index"].tolist() == [0]
    assert result.columns["time_valid"].tolist() == [1]
    assert (
        result.columns["clock_compatible"].tolist()
        == result.columns["mergeable"].tolist()
        == [1]
    )
    assert all(view.readonly and type(view.obj) is bytes for view in result.keys)
    assert all(view.readonly and view.format == "Q" for view in result.columns.values())
    assert not hasattr(result.columns, "__setitem__")
    for view in result.keys:
        with pytest.raises(TypeError):
            view[0] = 0


@pytest.mark.parametrize(
    "interval,clocks,valid,compatible,mergeable",
    [
        ((0, 0, 0, 1), ("capture-clock",), 1, 1, 1),
        ((0, 9, 0, 1), ("capture-clock",), 1, 1, 1),
        ((0, 10, 0, 1), ("capture-clock",), 1, 1, 0),
        ((0, 11, 0, 1), ("capture-clock",), 1, 1, 0),
        ((0, 0, NULL_ID, 0), (), 0, 0, 0),
        ((0, 1, NULL_ID, 1), (), 1, 0, 0),
        ((0, 1, 0, 1), ("other-clock",), 1, 0, 0),
        ((NULL_ID - 1, NULL_ID, 0, 1), ("capture-clock",), 1, 1, 1),
    ],
)
def test_temporal_grouping_eligibility_requires_complete_bounded_interval(
    timed_candidates, interval, clocks, valid, compatible, mergeable
):
    divergence, windows = timed_candidates([interval], clocks=clocks)
    result = incident_observations(rank_earliest(divergence, windows), POLICY)
    assert result.columns["time_valid"].tolist() == [valid]
    assert result.columns["clock_compatible"].tolist() == [compatible]
    assert result.columns["mergeable"].tolist() == [mergeable]
    assert result.columns["started_at_ns"].tolist() == [interval[0]]
    assert result.columns["finished_at_ns"].tolist() == [interval[1]]


def test_missing_timing_has_exact_observation_identity_without_temporal_merge(
    timed_candidates,
):
    divergence, windows = timed_candidates([(5, 5, 0, 1)])
    untimed = incident_observations(rank_earliest(divergence), POLICY)
    timed = incident_observations(rank_earliest(divergence, windows), POLICY)
    assert _key(untimed, "observation_key_id") == _key(timed, "observation_key_id")
    assert _key(untimed, "timing_key_id") != _key(timed, "timing_key_id")
    assert untimed.columns["mergeable"].tolist() == [0]


def test_snapshot_changes_preserve_group_but_distinguish_observations(
    timed_candidates, after_context
):
    original, windows = timed_candidates([(5, 5, 0, 1)])
    other, other_windows = timed_candidates(
        [(5, 5, 0, 1)],
        context=replace(after_context, snapshot_id="c" * 32, source_version="next-v1"),
    )
    first = incident_observations(rank_earliest(original, windows), POLICY)
    later = incident_observations(rank_earliest(other, other_windows), POLICY)
    assert _key(first, "group_key_id") == _key(later, "group_key_id")
    assert _key(first, "observation_key_id") != _key(later, "observation_key_id")


@pytest.mark.parametrize(
    "change", ["namespace", "scope", "schema", "profile", "mode", "window", "clock"]
)
def test_full_grouping_compatibility_changes_identity(
    timed_candidates, after_context, change
):
    original, windows = timed_candidates([(5, 5, 0, 1)])
    first = incident_observations(rank_earliest(original, windows), POLICY)
    context, policy = after_context, POLICY
    if change == "namespace":
        context = replace(context, source_namespace="源 namespace")
    elif change == "scope":
        context = replace(context, scope="selected scope")
    elif change in ("schema", "profile", "mode"):
        argument = {
            "schema": {"schema_id": sha256(b"other schema").hexdigest()},
            "profile": {"profile_id": Profile.LOGICAL.identity},
            "mode": {"mode": Mode.ORDERED},
        }[change]
        context = replace(context, fingerprint=replace(context.fingerprint, **argument))
    elif change == "window":
        policy = IncidentPolicy(NULL_ID, "capture-clock")
    else:
        policy = IncidentPolicy(10, "other-clock")
    divergence, later_windows = timed_candidates([(5, 5, 0, 1)], context=context)
    later = incident_observations(rank_earliest(divergence, later_windows), policy)
    assert _key(first, "group_key_id") != _key(later, "group_key_id")


def test_clock_dictionary_order_does_not_change_exact_identity(timed_candidates):
    first, windows = timed_candidates([(5, 5, 0, 1)], clocks=("capture-clock", "other"))
    other, other_windows = timed_candidates(
        [(5, 5, 1, 1)], clocks=("other", "capture-clock")
    )
    before = incident_observations(rank_earliest(first, windows), POLICY)
    after = incident_observations(rank_earliest(other, other_windows), POLICY)
    for name in ("group_key_id", "observation_key_id", "timing_key_id"):
        assert _key(before, name) == _key(after, name)


def test_distinct_artifact_candidates_keep_distinct_full_group_keys(timed_candidates):
    divergence, windows = timed_candidates([(0, 0, 0, 1), (1, 1, 0, 1)])
    result = incident_observations(rank_earliest(divergence, windows), POLICY)
    assert result.columns["candidate_index"].tolist() == [0, 1]
    assert _key(result, "group_key_id", 0) != _key(result, "group_key_id", 1)


def test_support_reference_order_is_canonical_and_missing_evidence_stays_distinct(
    lineage_graph, observations, after_context
):
    graph = lineage_graph([1, 2], [(9, 1, 2, 0, 0, NULL_ID), (4, 2, 2, 0, 0, NULL_ID)])
    before = observations([{"id": 2}])
    after = observations([{"id": 1}, {"id": 2, "value": 43}], context=after_context)
    evidence = Evidence(
        0, EvidenceKind.DECLARED, "fixture", graph.context.source_version, True
    )
    checks = [check_copy(graph, after, edge, evidence=evidence) for edge in (9, 4)]
    results = [
        incident_observations(
            rank_earliest(
                divergence_candidates(
                    LineageIndex(graph), before, after, checks=selected
                )
            ),
            POLICY,
        )
        for selected in (checks, list(reversed(checks)), [])
    ]
    assert _key(results[0], "observation_key_id") == _key(
        results[1], "observation_key_id"
    )
    assert _key(results[0], "observation_key_id") != _key(
        results[2], "observation_key_id"
    )
    references = json.loads(_key(results[0], "observation_key_id"))[-1]
    assert references == [
        ["4", "2", "2", "0", str(NULL_ID), 0],
        ["4", "2", "2", "0", str(NULL_ID), 1],
        ["9", "1", "2", "0", str(NULL_ID), 1],
    ]


def test_empty_candidate_input_produces_no_claims_or_unused_keys(timed_candidates):
    divergence, windows = timed_candidates([])
    result = incident_observations(rank_earliest(divergence, windows), POLICY)
    assert all(len(view) == 0 for view in (*result.keys, *result.columns.values()))


def test_support_references_stay_with_their_changed_endpoint(
    lineage_graph, observations, after_context
):
    graph = lineage_graph([1, 2], [(9, 1, 2, 0, 0, NULL_ID)])
    before = observations([{"id": 1}, {"id": 2}])
    after = observations(
        [{"id": 1, "value": 44}, {"id": 2, "value": 43}], context=after_context
    )
    check = check_copy(graph, after, 9)
    result = incident_observations(
        rank_earliest(
            divergence_candidates(LineageIndex(graph), before, after, checks=[check])
        ),
        POLICY,
    )
    source = json.loads(_key(result, "observation_key_id", 0))[-1]
    target = json.loads(_key(result, "observation_key_id", 1))[-1]
    assert source == [["9", "1", "2", "0", str(NULL_ID), 0]]
    assert target == [["9", "1", "2", "0", str(NULL_ID), 1]]


@pytest.mark.parametrize("identifier", [-1, True, NULL_ID, "0"])
def test_key_lookup_rejects_invalid_ids(timed_candidates, identifier):
    divergence, _ = timed_candidates([(0, 0, NULL_ID, 0)])
    result = incident_observations(rank_earliest(divergence), POLICY)
    with pytest.raises(KeyError):
        result.resolve_key(identifier)


@pytest.mark.parametrize("window", [0, -1, True, 1.5, NULL_ID + 1])
def test_policy_requires_explicit_positive_bounded_window(window):
    with pytest.raises(ValueError, match="positive uint64"):
        IncidentPolicy(window, "clock")


@pytest.mark.parametrize("clock", [None, "", 1])
def test_policy_requires_explicit_clock_identity(clock):
    with pytest.raises(ValueError, match="clock_domain"):
        IncidentPolicy(1, clock)


@pytest.mark.parametrize("invalid", [None, object()])
def test_identity_api_requires_real_ranking_and_policy(timed_candidates, invalid):
    divergence, _ = timed_candidates([])
    ranking = rank_earliest(divergence)
    with pytest.raises(TypeError, match="EarliestResult and IncidentPolicy"):
        incident_observations(invalid, POLICY)
    with pytest.raises(TypeError, match="EarliestResult and IncidentPolicy"):
        incident_observations(ranking, invalid)
