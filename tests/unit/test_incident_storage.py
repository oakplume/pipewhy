from array import array
from dataclasses import replace
import json

import pytest

from pipewhy.lineage import (
    IncidentFlags,
    IncidentPolicy,
    IncidentRegistry,
    LineageIndex,
    check_copy,
    divergence_candidates,
    incident_observations,
    rank_earliest,
)
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID

POLICY = IncidentPolicy(10, "capture-clock")


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _mutable_state(registry):
    return {
        name: array("B" if name in ("metadata", "keys_payload") else "Q", view)
        for name, view in registry.export_arrays().items()
    }


def _edit_key(state, column, transform):
    keys = LabelDictionary.from_arrays(
        *(state[name] for name in ("keys_payload", "keys_offsets", "keys_lengths"))
    )
    selected = state[column][0]
    changed = LabelDictionary()
    for index in range(len(keys)):
        text = keys.resolve(index)
        if index == selected:
            text = transform(text)
        assert changed.intern(text) == index
    for name, values in zip(
        ("keys_payload", "keys_offsets", "keys_lengths"),
        changed.export_arrays(),
        strict=True,
    ):
        state[name] = array("B" if name == "keys_payload" else "Q", values)


def _replace_item(value, index, replacement):
    value[index] = replacement
    return value


@pytest.fixture
def registry_state(incident_source):
    registry = IncidentRegistry("d" * 32, POLICY)
    for sequence, start in enumerate((0, 5, 12), 1):
        registry = registry.register(incident_source(sequence, start)).registry
    return _mutable_state(registry)


@pytest.mark.parametrize(
    "kind", ["empty", "known", "unknown", "late", "wide", "unicode"]
)
def test_export_reload_preserves_full_state_and_owns_input(
    kind, incident_source, after_context
):
    policy = IncidentPolicy(10, "捕获-clock") if kind == "unicode" else POLICY
    registry = IncidentRegistry("d" * 32, policy)
    intervals = (
        []
        if kind == "empty"
        else (
            [(10, 10), (5, 5), (12, 12)]
            if kind == "late"
            else [(0, 10), (5, 5)] if kind == "wide" else [(0, 0), (5, 5)]
        )
    )
    for sequence, (start, finish) in enumerate(intervals, 1):
        source = incident_source(
            sequence,
            start,
            finish,
            known=kind != "unknown",
            clock=policy.clock_domain,
            policy=policy,
            context=(
                replace(after_context, source_namespace="源")
                if kind == "unicode"
                else after_context
            ),
        )
        registry = registry.register(source).registry
    exported = registry.export_arrays()
    assert not hasattr(exported, "__setitem__")
    assert all(view.readonly and type(view.obj) is bytes for view in exported.values())
    state = _mutable_state(registry)
    loaded = IncidentRegistry.from_arrays(state)
    assert (
        loaded.registry_id == registry.registry_id and loaded.policy == registry.policy
    )
    assert (
        loaded.episode_count == registry.episode_count
        and loaded.observation_count == registry.observation_count
    )
    assert {name: view.tobytes() for name, view in loaded.export_arrays().items()} == {
        name: view.tobytes() for name, view in exported.items()
    }
    state["metadata"][0] = 0
    assert (
        loaded.export_arrays()["metadata"].tobytes() == exported["metadata"].tobytes()
    )


def test_reloaded_registry_reuses_ids_and_extends_existing_episode(incident_source):
    first_source = incident_source(1, 0)
    registry = IncidentRegistry("d" * 32, POLICY).register(first_source).registry
    loaded = IncidentRegistry.from_arrays(registry.export_arrays())
    repeated = loaded.register(first_source)
    recurrence = repeated.registry.register(incident_source(2, 9))
    assert repeated.columns["flags"].tolist() == [IncidentFlags.REPEATED]
    assert recurrence.columns["incident_id"].tolist() == [0]
    assert recurrence.columns["flags"].tolist() == [IncidentFlags.RECURRENCE]
    assert recurrence.registry.episodes["occurrence_count"].tolist() == [2]
    assert registry.observation_count == loaded.observation_count == 1


def test_support_references_with_self_edge_round_trip(
    lineage_graph, observations, after_context
):
    graph = lineage_graph([0, 1], [(4, 0, 1, 0, 0, NULL_ID), (9, 1, 1, 0, 0, NULL_ID)])
    before = observations([{"id": 0}, {"id": 1}])
    after = observations(
        [{"id": 0, "value": 43}, {"id": 1, "value": 44}], context=after_context
    )
    checks = [check_copy(graph, after, edge) for edge in (9, 4)]
    source = incident_observations(
        rank_earliest(
            divergence_candidates(LineageIndex(graph), before, after, checks=checks)
        ),
        POLICY,
    )
    registry = IncidentRegistry("d" * 32, POLICY).register(source).registry
    loaded = IncidentRegistry.from_arrays(registry.export_arrays())
    assert loaded.episode_count == loaded.observation_count == 2
    assert (
        loaded.register(source).columns["flags"].tolist()
        == [IncidentFlags.REPEATED | IncidentFlags.TIME_UNKNOWN] * 2
    )


@pytest.mark.parametrize("mutation", ["missing", "extra", "dtype", "align"])
def test_registry_inventory_shapes_and_dtypes_are_enforced(registry_state, mutation):
    if mutation == "missing":
        registry_state.pop("metadata")
    elif mutation == "extra":
        registry_state["extra"] = array("Q")
    elif mutation == "dtype":
        registry_state["episodes_anchor_valid"] = array("B", [1, 1])
    else:
        registry_state["episodes_anchor_valid"] = array("Q", [1])
    with pytest.raises((ValueError, TypeError)):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "field,replacement",
    [
        ("schema_version", "2.0"),
        ("policy", "other"),
        ("late_policy", "rewrite"),
        ("registry_id", "invalid"),
        ("recurrence_window_ns", "01"),
        ("recurrence_window_ns", "0"),
        ("clock_domain", None),
        ("extra", "unexpected"),
    ],
)
def test_unknown_or_malformed_registry_metadata_fails(
    registry_state, field, replacement
):
    metadata = json.loads(registry_state["metadata"].tobytes())
    metadata[field] = replacement
    registry_state["metadata"] = array("B", _canonical(metadata).encode())
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize("raw", [b"[]", b"{}", b"null", b"not-json", b"\xff"])
def test_invalid_metadata_json_or_utf8_fails(registry_state, raw):
    registry_state["metadata"] = array("B", raw)
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


def test_noncanonical_metadata_and_keys_fail(registry_state):
    original = registry_state["metadata"]
    registry_state["metadata"] = array(
        "B", json.dumps(json.loads(original.tobytes()), indent=2).encode()
    )
    with pytest.raises(ValueError, match="noncanonical"):
        IncidentRegistry.from_arrays(registry_state)
    registry_state["metadata"] = original
    _edit_key(
        registry_state,
        "events_observation_key_id",
        lambda text: json.dumps(json.loads(text), indent=2),
    )
    with pytest.raises(ValueError, match="canonical versioned"):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "column,value",
    [
        ("events_observation_key_id", NULL_ID),
        ("events_timing_key_id", NULL_ID),
        ("events_incident_id", 99),
        ("events_flags", 0),
        ("episodes_occurrence_count", 99),
        ("episodes_group_key_id", NULL_ID),
        ("episodes_anchor_at_ns", 99),
        ("episodes_anchor_valid", 0),
        ("episodes_mergeable", 0),
        ("episodes_last_started_at_ns", 99),
    ],
)
def test_inconsistent_assignments_references_and_summaries_fail_replay(
    registry_state, column, value
):
    registry_state[column][0] = value
    with pytest.raises(ValueError, match="dictionary|replay"):
        IncidentRegistry.from_arrays(registry_state)


def test_duplicate_persisted_observations_are_not_counted_again(registry_state):
    for name in ("observation_key_id", "timing_key_id", "incident_id", "flags"):
        column = registry_state["events_" + name]
        column.append(column[0])
    with pytest.raises(ValueError, match="assignment differs"):
        IncidentRegistry.from_arrays(registry_state)


def test_unreferenced_dictionary_entries_are_rejected(registry_state):
    keys = LabelDictionary.from_arrays(
        *(
            registry_state[name]
            for name in ("keys_payload", "keys_offsets", "keys_lengths")
        )
    )
    keys.intern("unused key")
    for name, view in zip(
        ("keys_payload", "keys_offsets", "keys_lengths"),
        keys.export_arrays(),
        strict=True,
    ):
        registry_state[name] = array("B" if name == "keys_payload" else "Q", view)
    with pytest.raises(ValueError, match="keys differ"):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "index,replacement",
    [
        (0, "other"),
        (1, "11"),
        (2, "other"),
        (3, ""),
        (4, ""),
        (5, str(NULL_ID)),
        (5, "01"),
        (6, "other"),
        (7, "f" * 64),
        (8, "e" * 64),
        (9, "invalid"),
        (10, "unordered"),
    ],
)
def test_invalid_full_group_identities_fail(registry_state, index, replacement):
    def edit(text):
        value = json.loads(text)
        group = _replace_item(json.loads(value[1]), index, replacement)
        value[1] = _canonical(group)
        return _canonical(value)

    _edit_key(registry_state, "events_observation_key_id", edit)
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "index,replacement",
    [(0, "other"), (2, "invalid"), (4, str(NULL_ID)), (6, ""), (7, {})],
)
def test_invalid_observation_identities_fail(registry_state, index, replacement):
    _edit_key(
        registry_state,
        "events_observation_key_id",
        lambda text: _canonical(_replace_item(json.loads(text), index, replacement)),
    )
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "reference",
    [
        {},
        [],
        ["9", "0", "1", "0", str(NULL_ID), True],
        ["9", "0", "1", "0", str(NULL_ID), 2],
        ["9", "0", "1", str(NULL_ID), str(NULL_ID), 0],
    ],
)
def test_malformed_support_references_fail(registry_state, reference):
    _edit_key(
        registry_state,
        "events_observation_key_id",
        lambda text: _canonical(_replace_item(json.loads(text), 7, [reference])),
    )
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "references",
    [
        [["9", "1", "2", "0", str(NULL_ID), 0]],
        [["9", "0", "1", "0", str(NULL_ID), 0]] * 2,
        [["9", "0", "1", "0", str(NULL_ID), 0], ["2", "0", "1", "0", str(NULL_ID), 0]],
        [["9", "0", "1", "0", str(NULL_ID), 0], ["9", "2", "0", "0", str(NULL_ID), 1]],
    ],
)
def test_wrong_endpoint_duplicate_unsorted_and_conflicting_supports_fail(
    registry_state, references
):
    _edit_key(
        registry_state,
        "events_observation_key_id",
        lambda text: _canonical(_replace_item(json.loads(text), 7, references)),
    )
    with pytest.raises(
        ValueError, match="endpoint references|edge references conflict"
    ):
        IncidentRegistry.from_arrays(registry_state)


@pytest.mark.parametrize(
    "index,replacement",
    [
        (0, "other"),
        (1, True),
        (1, 2),
        (2, ""),
        (2, 1),
        (3, ""),
        (3, "01"),
        (3, "-1"),
        (3, "١"),
        (3, str(NULL_ID + 1)),
        (3, "9" * 21),
        (3, True),
        (3, "1"),
    ],
)
def test_malformed_or_inconsistent_timing_keys_fail(registry_state, index, replacement):
    _edit_key(
        registry_state,
        "events_timing_key_id",
        lambda text: _canonical(_replace_item(json.loads(text), index, replacement)),
    )
    with pytest.raises(ValueError):
        IncidentRegistry.from_arrays(registry_state)


def test_unknown_timing_cannot_keep_clock_or_nonzero_endpoints(registry_state):
    _edit_key(
        registry_state,
        "events_timing_key_id",
        lambda text: _canonical(
            ["observation-window-v1", 0, "capture-clock", "0", "0"]
        ),
    )
    with pytest.raises(ValueError, match="endpoints/validity"):
        IncidentRegistry.from_arrays(registry_state)
