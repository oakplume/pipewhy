from dataclasses import replace
import random

import pytest

from pipewhy.compare import Reason, Status
from pipewhy.lineage import (
    ImpactFlags,
    LineageIndex,
    Relation,
    divergence_candidates,
    impact,
)
from pipewhy.model.tables import NULL_ID


def _edges(pairs):
    return [
        (index, source, target, kind, 0, 0 if kind == Relation.TRANSFORM else NULL_ID)
        for index, (source, target, kind) in enumerate(pairs)
    ]


@pytest.fixture
def branching_index(lineage_graph):
    return LineageIndex(
        lineage_graph(
            [6, 3, 1, 5, 2, 4],
            _edges(
                [
                    (1, 2, 0),
                    (1, 3, 1),
                    (2, 4, 2),
                    (3, 4, 0),
                    (4, 2, 0),
                    (4, 5, 0),
                ]
            ),
        )
    )


def test_diamond_cycle_and_repeated_roots_have_unique_counts(branching_index):
    result = impact(branching_index, iter([1, 2, 1, 2]))
    assert result.start_ids.tolist() == [1, 2]
    assert result.columns["artifact_id"].tolist() == [3, 4, 5]
    assert result.potential_count == 3 and result.observed_changed_count == 0
    assert result.divergence is None
    assert result.relations == tuple(Relation) and result.include_starts is False
    assert (
        result.columns["flags"].tolist()
        == [ImpactFlags.POTENTIAL | ImpactFlags.WITHOUT_OBSERVATION_ROW] * 3
    )
    assert result.columns["comparison_index"].tolist() == [NULL_ID] * 3
    assert result.columns["status"].tolist() == [Status.UNKNOWN] * 3
    assert result.columns["reason"].tolist() == [Reason.SELECTION_UNAVAILABLE] * 3
    assert result.start_ids.readonly and all(
        values.readonly for values in result.columns.values()
    )
    assert not hasattr(result.columns, "__setitem__")
    with pytest.raises(TypeError):
        result.start_ids[0] = 6


def test_include_starts_is_explicit_and_empty_relation_filter_has_zero_hop_only(
    branching_index,
):
    result = impact(branching_index, [2, 1], include_starts=True)
    assert result.columns["artifact_id"].tolist() == [1, 2, 3, 4, 5]
    assert result.potential_count == 5
    assert impact(branching_index, [1, 2], relations=[]).potential_count == 0
    roots = impact(branching_index, [2, 1], relations=[], include_starts=True)
    assert roots.columns["artifact_id"].tolist() == [1, 2]
    assert roots.relations == ()


def test_relation_filter_is_canonical_and_affects_traversal(branching_index):
    result = impact(branching_index, [1], relations=[Relation.COPY, 0])
    assert result.columns["artifact_id"].tolist() == [2]
    assert result.relations == (Relation.COPY,)


def test_observed_downstream_change_requires_direct_compatible_content_evidence(
    branching_index, observations, after_context
):
    before = observations([{"id": i} for i in range(1, 7)])
    after = observations(
        [
            {"id": 1, "value": 43},
            {"id": 2, "value": 44},
            {"id": 3},
            {"id": 4, "status": 2},
            {"id": 5, "parent": 3},
            {"id": 6, "value": 45},
        ],
        context=after_context,
    )
    divergence = divergence_candidates(branching_index, before, after)
    result = impact(branching_index, [1], divergence=divergence)
    assert result.divergence is divergence
    assert result.columns["artifact_id"].tolist() == [2, 3, 4, 5]
    assert result.potential_count == 4 and result.observed_changed_count == 1
    assert result.columns["status"].tolist() == [
        Status.CHANGED,
        Status.SAME,
        Status.UNKNOWN,
        Status.CHANGED,
    ]
    assert result.columns["reason"].tolist() == [
        Reason.VALUE_CHANGED,
        Reason.NONE,
        Reason.READ_ERROR,
        Reason.PARENT_CHANGED,
    ]
    assert result.columns["flags"].tolist() == [
        ImpactFlags.POTENTIAL | ImpactFlags.OBSERVED_DOWNSTREAM_CHANGE,
        ImpactFlags.POTENTIAL,
        ImpactFlags.POTENTIAL,
        ImpactFlags.POTENTIAL,
    ]
    assert result.columns["comparison_index"].tolist() == [1, 2, 3, 4]
    # Node 6 changed, but it is disconnected; node 1 is a selected start.
    assert divergence.candidates["artifact_id"].tolist() == [1, 2, 6]


def test_observation_absence_and_presence_changes_do_not_become_propagation(
    branching_index, observations, after_context
):
    before = observations([{"id": 2}])
    after = observations([{"id": 3}], context=after_context)
    result = impact(
        branching_index,
        [1],
        divergence=divergence_candidates(branching_index, before, after),
    )
    assert result.columns["status"].tolist() == [
        Status.REMOVED,
        Status.ADDED,
        Status.UNKNOWN,
        Status.UNKNOWN,
    ]
    assert result.columns["comparison_index"].tolist() == [0, 1, NULL_ID, NULL_ID]
    assert result.observed_changed_count == 0
    assert (
        result.columns["flags"].tolist()
        == [ImpactFlags.POTENTIAL] * 2
        + [ImpactFlags.POTENTIAL | ImpactFlags.WITHOUT_OBSERVATION_ROW] * 2
    )


def test_incompatible_comparison_context_is_retained_even_when_no_rows_align(
    branching_index, observations, after_context
):
    before = observations([], context=replace(after_context, scope="other"))
    after = observations([], context=after_context)
    divergence = divergence_candidates(branching_index, before, after)
    result = impact(branching_index, [1], divergence=divergence)
    assert result.columns["status"].tolist() == [Status.INCOMPARABLE] * 4
    assert result.columns["reason"].tolist() == [Reason.SCOPE_MISMATCH] * 4
    assert result.observed_changed_count == 0


def test_partial_graph_and_data_failures_remain_separate_metadata(
    lineage_graph, observations, after_context
):
    index = LineageIndex(lineage_graph([1, 2], _edges([(1, 2, 0)])))
    partial = LineageIndex(
        lineage_graph(
            [1, 2],
            _edges([(1, 2, 0)]),
            context=replace(
                index.graph.context, coverage="PARTIAL", failures=("MISSING_BRANCH",)
            ),
        )
    )
    before = observations([{"id": 2}])
    after = observations(
        [{"id": 2, "value": 43}],
        context=replace(after_context, capture_failures=("UNRELATED_READ_FAILURE",)),
    )
    divergence = divergence_candidates(partial, before, after)
    result = impact(partial, [1], divergence=divergence)
    assert result.observed_changed_count == result.potential_count == 1
    assert result.columns["flags"][0] & ImpactFlags.GRAPH_INCOMPLETE
    assert result.graph.failures == ("MISSING_BRANCH",)
    assert result.divergence is not None
    assert result.divergence.comparison.after.capture_failures == (
        "UNRELATED_READ_FAILURE",
    )


@pytest.mark.parametrize("seed", range(32))
def test_multi_source_impact_agrees_with_independent_fixed_point_oracle(
    lineage_graph, seed
):
    rng = random.Random(seed)
    pairs = [(rng.randrange(8), rng.randrange(8), rng.randrange(3)) for _ in range(20)]
    roots = [rng.randrange(8) for _ in range(4)]
    relations = {kind for kind in range(3) if rng.randrange(2)}
    expected = set(roots)
    while True:
        expanded = expected | {
            target
            for source, target, kind in pairs
            if source in expected and kind in relations
        }
        if expanded == expected:
            break
        expected = expanded
    index = LineageIndex(lineage_graph(range(8), _edges(pairs)))
    for include_starts in (False, True):
        result = impact(
            index, roots, relations=relations, include_starts=include_starts
        )
        expected_ids = expected if include_starts else expected - set(roots)
        assert result.columns["artifact_id"].tolist() == sorted(expected_ids)
        assert result.potential_count == len(expected_ids)
        assert result.start_ids.tolist() == sorted(set(roots))


def test_empty_starts_and_disconnected_nodes_are_known_empty(
    branching_index, lineage_graph
):
    for index, starts in (
        (branching_index, []),
        (branching_index, [6]),
        (LineageIndex(lineage_graph([], [])), []),
    ):
        result = impact(index, starts)
        assert result.potential_count == result.observed_changed_count == 0


@pytest.mark.parametrize("identifier", [-1, True, NULL_ID, NULL_ID + 1, "1"])
def test_invalid_starts_fail(branching_index, identifier):
    with pytest.raises(ValueError, match="non-sentinel uint64"):
        impact(branching_index, [1, identifier])


def test_unknown_start_is_not_silently_dropped(branching_index):
    with pytest.raises(KeyError, match="outside the captured"):
        impact(branching_index, [1, 99])


@pytest.mark.parametrize(
    "options",
    [
        {"include_starts": 1},
        {"relations": [True]},
        {"relations": [3]},
        {"relations": ["copy"]},
    ],
)
def test_invalid_options_fail(branching_index, options):
    with pytest.raises(ValueError):
        impact(branching_index, [1], **options)


@pytest.mark.parametrize("invalid", [None, object()])
def test_invalid_indexes_fail(invalid):
    with pytest.raises(TypeError, match="LineageIndex"):
        impact(invalid, [])


@pytest.mark.parametrize("invalid", [object(), {}])
def test_invalid_divergence_metadata_fails(branching_index, invalid):
    with pytest.raises(TypeError, match="DivergenceResult"):
        impact(branching_index, [1], divergence=invalid)


def test_divergence_from_another_graph_context_fails(branching_index, observations):
    divergence = divergence_candidates(
        branching_index, observations([]), observations([])
    )
    divergence = divergence._replace(
        graph=replace(divergence.graph, source_version="other")
    )
    with pytest.raises(ValueError, match="same lineage context"):
        impact(branching_index, [1], divergence=divergence)
