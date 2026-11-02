from dataclasses import replace

import pytest

from pipewhy.lineage import (
    IncidentFlags,
    IncidentPolicy,
    IncidentRegistry,
    incident_observations,
    rank_earliest,
)
from pipewhy.model.tables import NULL_ID

POLICY = IncidentPolicy(10, "capture-clock")


def test_registry_ids_are_scoped_and_updates_leave_previous_snapshots_unchanged(
    incident_source,
):
    registry = IncidentRegistry("d" * 32, POLICY)
    source = incident_source(1)
    update = registry.register(source)
    result = update.registry
    assert registry.episode_count == registry.observation_count == 0
    assert result.episode_count == result.observation_count == 1
    assert result.registry_id == "d" * 32 and result.policy is POLICY
    assert update.input is source
    assert update.columns["candidate_index"].tolist() == [0]
    assert (
        update.columns["incident_id"].tolist()
        == update.columns["observation_index"].tolist()
        == [0]
    )
    assert update.columns["flags"].tolist() == [IncidentFlags.NEW_EPISODE]
    assert result.episodes["anchor_at_ns"].tolist() == [0]
    assert (
        result.episodes["anchor_valid"].tolist()
        == result.episodes["mergeable"].tolist()
        == [1]
    )
    assert result.episodes["occurrence_count"].tolist() == [1]
    assert result.resolve_key(result.episodes["group_key_id"][0]) == source.resolve_key(
        source.columns["group_key_id"][0]
    )
    assert result.resolve_key(
        result.observations["observation_key_id"][0]
    ) == source.resolve_key(source.columns["observation_key_id"][0])
    other = IncidentRegistry("e" * 32, POLICY).register(source)
    assert other.columns["incident_id"].tolist() == [0]
    assert other.registry.registry_id != result.registry_id


def test_exact_repeat_reuses_assignment_without_inflating_count(incident_source):
    source = incident_source(1, 5)
    initial = IncidentRegistry("d" * 32, POLICY).register(source).registry
    repeated = initial.register(source)
    assert repeated.columns["incident_id"].tolist() == [0]
    assert repeated.columns["observation_index"].tolist() == [0]
    assert repeated.columns["flags"].tolist() == [IncidentFlags.REPEATED]
    assert repeated.registry.episode_count == repeated.registry.observation_count == 1
    assert repeated.registry.episodes["occurrence_count"].tolist() == [1]


def test_half_open_anchored_windows_count_distinct_observations(incident_source):
    registry = IncidentRegistry("d" * 32, POLICY)
    assignments = []
    for sequence, start in enumerate((0, 5, 9, 10, 19, 20), 1):
        update = registry.register(incident_source(sequence, start))
        assignments.extend(update.columns["incident_id"])
        registry = update.registry
    assert assignments == [0, 0, 0, 1, 1, 2]
    assert registry.episodes["anchor_at_ns"].tolist() == [0, 10, 20]
    assert registry.episodes["last_started_at_ns"].tolist() == [9, 19, 20]
    assert registry.episodes["occurrence_count"].tolist() == [3, 2, 1]
    assert registry.observation_count == 6


@pytest.mark.parametrize("finish,expected", [(9, 0), (10, 1)])
def test_whole_interval_must_be_inside_episode_window(
    incident_source, finish, expected
):
    registry = (
        IncidentRegistry("d" * 32, POLICY).register(incident_source(1, 0)).registry
    )
    update = registry.register(incident_source(2, 5, finish))
    assert update.columns["incident_id"].tolist() == [expected]
    assert update.registry.episodes["occurrence_count"].tolist() == (
        [2] if expected == 0 else [1, 1]
    )


def test_wide_interval_stays_separate_and_cannot_anchor_mergeable_episode(
    incident_source,
):
    first = IncidentRegistry("d" * 32, POLICY).register(incident_source(1, 0, 10))
    assert first.columns["flags"].tolist() == [
        IncidentFlags.NEW_EPISODE | IncidentFlags.WINDOW_AMBIGUOUS
    ]
    assert first.registry.episodes["mergeable"].tolist() == [0]
    second = first.registry.register(incident_source(2, 1))
    third = second.registry.register(incident_source(3, 2))
    assert (
        second.columns["incident_id"].tolist()
        == third.columns["incident_id"].tolist()
        == [1]
    )
    assert third.columns["flags"].tolist() == [IncidentFlags.RECURRENCE]
    assert third.registry.episodes["occurrence_count"].tolist() == [1, 2]


@pytest.mark.parametrize(
    "known,clock", [(False, None), (True, None), (True, "unrelated-clock")]
)
def test_unknown_or_incompatible_clocks_dedupe_exact_repeats_only(
    incident_source, known, clock
):
    source = incident_source(1, 5, known=known, clock=clock)
    first = IncidentRegistry("d" * 32, POLICY).register(source)
    second = first.registry.register(incident_source(2, 5, known=known, clock=clock))
    repeated = second.registry.register(source)
    assert (
        first.columns["flags"].tolist()
        == second.columns["flags"].tolist()
        == [IncidentFlags.NEW_EPISODE | IncidentFlags.TIME_UNKNOWN]
    )
    assert second.columns["incident_id"].tolist() == [1]
    assert repeated.columns["incident_id"].tolist() == [0]
    assert repeated.columns["flags"].tolist() == [
        IncidentFlags.REPEATED | IncidentFlags.TIME_UNKNOWN
    ]
    assert repeated.registry.episodes["occurrence_count"].tolist() == [1, 1]
    assert repeated.registry.episodes["anchor_valid"].tolist() == [0, 0]


def test_late_inputs_get_separate_stable_episodes_without_reanchoring(incident_source):
    registry = IncidentRegistry("d" * 32, POLICY)
    sources = [
        incident_source(index, start)
        for index, start in enumerate((10, 12, 5, 6, 13), 1)
    ]
    assignments, flags = [], []
    for source in sources:
        update = registry.register(source)
        assignments.extend(update.columns["incident_id"])
        flags.extend(update.columns["flags"])
        registry = update.registry
    assert assignments == [0, 0, 1, 2, 0]
    assert flags == [
        IncidentFlags.NEW_EPISODE,
        IncidentFlags.RECURRENCE,
        IncidentFlags.NEW_EPISODE | IncidentFlags.LATE,
        IncidentFlags.NEW_EPISODE | IncidentFlags.LATE,
        IncidentFlags.RECURRENCE,
    ]
    assert registry.episodes["anchor_at_ns"].tolist() == [10, 5, 6]
    assert registry.episodes["mergeable"].tolist() == [1, 0, 0]
    assert registry.episodes["occurrence_count"].tolist() == [3, 1, 1]
    repeated = registry.register(sources[2])
    assert repeated.columns["flags"].tolist() == [
        IncidentFlags.REPEATED | IncidentFlags.LATE
    ]
    assert repeated.columns["incident_id"].tolist() == [1]
    assert repeated.registry.observation_count == 5


def test_duplicate_is_checked_before_current_lateness(incident_source):
    source = incident_source(1, 0)
    registry = IncidentRegistry("d" * 32, POLICY).register(source).registry
    registry = registry.register(incident_source(2, 5)).registry
    repeated = registry.register(source)
    assert repeated.columns["flags"].tolist() == [IncidentFlags.REPEATED]
    assert repeated.registry.episodes["occurrence_count"].tolist() == [2]


def test_time_arithmetic_does_not_wrap_uint64_at_window_end(incident_source):
    registry = (
        IncidentRegistry("d" * 32, POLICY)
        .register(incident_source(1, NULL_ID - 1))
        .registry
    )
    update = registry.register(incident_source(2, NULL_ID))
    assert update.columns["incident_id"].tolist() == [0]
    assert update.registry.episodes["last_started_at_ns"].tolist() == [NULL_ID]
    assert update.registry.episodes["occurrence_count"].tolist() == [2]


def test_same_data_observation_with_changed_timing_fails_without_mutation(
    incident_source,
):
    registry = (
        IncidentRegistry("d" * 32, POLICY).register(incident_source(1, 0, 2)).registry
    )
    before = {name: values.tobytes() for name, values in registry.observations.items()}
    with pytest.raises(ValueError, match="conflicting timing"):
        registry.register(incident_source(1, 0, 3))
    assert registry.observation_count == registry.episode_count == 1
    assert {
        name: values.tobytes() for name, values in registry.observations.items()
    } == before


def test_full_group_contexts_cannot_merge_temporally(incident_source, after_context):
    registry = (
        IncidentRegistry("d" * 32, POLICY).register(incident_source(1, 0)).registry
    )
    other = incident_source(2, 1, context=replace(after_context, scope="other"))
    update = registry.register(other)
    assert update.columns["incident_id"].tolist() == [1]
    assert update.registry.episodes["occurrence_count"].tolist() == [1, 1]


def test_empty_registration_produces_no_unused_keys_or_episodes(timed_candidates):
    divergence, _ = timed_candidates([])
    source = incident_observations(rank_earliest(divergence), POLICY)
    registry = IncidentRegistry("d" * 32, POLICY)
    update = registry.register(source)
    assert update.registry.episode_count == update.registry.observation_count == 0
    assert all(len(values) == 0 for values in update.columns.values())


def test_all_public_registry_outputs_are_immutable_snapshots(incident_source):
    first = IncidentRegistry("d" * 32, POLICY).register(incident_source(1))
    for columns in (
        first.columns,
        first.registry.episodes,
        first.registry.observations,
    ):
        assert not hasattr(columns, "__setitem__")
        for values in columns.values():
            assert values.readonly and type(values.obj) is bytes
            with pytest.raises(TypeError):
                values[0] = 99
    for name, value in (
        ("registry_id", "e" * 32),
        ("policy", POLICY),
        ("episodes", {}),
        ("observations", {}),
    ):
        with pytest.raises(AttributeError):
            setattr(first.registry, name, value)


@pytest.mark.parametrize("invalid", [None, object()])
def test_invalid_source_and_policy_fail(incident_source, invalid):
    with pytest.raises(TypeError, match="IncidentPolicy"):
        IncidentRegistry("d" * 32, invalid)
    registry = IncidentRegistry("d" * 32, POLICY)
    with pytest.raises(TypeError, match="IncidentObservations"):
        registry.register(invalid)
    with pytest.raises(ValueError, match="policy/configuration"):
        registry.register(
            incident_source(1, policy=IncidentPolicy(11, "capture-clock"))
        )


@pytest.mark.parametrize("identifier", ["", "D" * 32, "a" * 31, "g" * 32])
def test_registry_identity_requires_canonical_full_identifier(identifier):
    with pytest.raises(ValueError):
        IncidentRegistry(identifier, POLICY)


def test_registry_capacity_fails_instead_of_wrapping_identifiers(
    incident_source, monkeypatch
):
    registry = (
        IncidentRegistry("d" * 32, POLICY)
        .register(incident_source(1, known=False))
        .registry
    )
    registry = registry.register(incident_source(2, known=False)).registry
    monkeypatch.setattr("pipewhy.lineage.incidents.NULL_ID", 2)
    with pytest.raises(OverflowError, match="uint64 capacity"):
        registry.register(incident_source(3, known=False))
    assert registry.episode_count == registry.observation_count == 2
