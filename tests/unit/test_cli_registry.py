from dataclasses import replace
from pathlib import Path

import pytest

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.cli.registry import bind_registry, load_registry, save_registry
from pipewhy.lineage import (
    IncidentRegistry,
    IncidentPolicy,
    divergence_candidates,
    rank_earliest,
    incident_observations,
)
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


def observations(before, after, policy):
    return incident_observations(
        rank_earliest(
            divergence_candidates(after.index, before.observations, after.observations)
        ),
        policy,
    )


@pytest.fixture
def registry_inputs(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(
        scan_fixture(source, store, "baseline-v1", snapshot_id="a" * 32)
    )
    after = load_capture(
        scan_fixture(source, store, "mutation-v1", snapshot_id="b" * 32)
    )
    policy = IncidentPolicy(100, "explicit-clock")
    incoming = observations(before, after, policy)
    registry = IncidentRegistry("f" * 32, policy).register(incoming).registry
    return store, before, after, registry, incoming


def test_registry_save_reopen_and_repeat_preserve_counts_without_relabeling_source_coverage(
    registry_inputs,
):
    store, _, after, registry, incoming = registry_inputs
    saved = save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    assert saved.metadata.returned_records == saved.metadata.expected_records == 1
    assert saved.metadata.source_version == "incident-registry-v1"
    assert saved.metadata.source_consistency == "immutable-derived-registry"
    assert saved.metadata.snapshot_id != registry.registry_id
    restored = load_registry(store.open("c" * 32))
    assert restored.registry_id == registry.registry_id
    assert restored.policy == registry.policy
    repeated = restored.register(incoming).registry
    assert repeated.observation_count == repeated.episode_count == 1
    child = save_registry(
        repeated, store, after.snapshot.metadata, "d" * 32, parent_id="c" * 32
    )
    assert child.metadata.parent_id == "c" * 32
    assert (
        load_registry(child).observations["observation_key_id"].tolist()
        == restored.observations["observation_key_id"].tolist()
    )
    assert load_registry(store.open("c" * 32)).observation_count == 1
    with pytest.raises(FileExistsError):
        save_registry(registry, store, after.snapshot.metadata, "c" * 32)


def test_append_to_loaded_registry_preserves_parent_and_counts_distinct_capture_evidence(
    registry_inputs,
):
    store, before, after, registry, _ = registry_inputs
    save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    next_capture = load_capture(
        scan_fixture(
            SourceConfiguration("local-fixture", FIXTURES),
            store,
            "mutation-v1",
            snapshot_id="e" * 32,
        )
    )
    incoming = observations(before, next_capture, registry.policy)
    appended = load_registry(store.open("c" * 32)).register(incoming).registry
    child = save_registry(
        appended, store, next_capture.snapshot.metadata, "d" * 32, parent_id="c" * 32
    )
    assert (
        load_registry(child).observation_count
        == load_registry(child).episode_count
        == 2
    )
    assert load_registry(store.open("c" * 32)).observation_count == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_version", "other"),
        ("source_consistency", "other"),
        ("resolution", "value"),
        ("coverage", "PARTIAL"),
    ],
)
def test_wrong_registry_envelope_is_rejected(registry_inputs, field, value):
    store, _, after, registry, _ = registry_inputs
    saved = save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    changes = {field: value}
    if field == "coverage":
        changes["failures"] = ("partial",)
    with pytest.raises(ValueError, match="supported derived incident"):
        load_registry(saved._replace(metadata=replace(saved.metadata, **changes)))


def test_capture_payloads_and_wrong_registry_counts_are_not_guessed(registry_inputs):
    store, _, after, registry, _ = registry_inputs
    with pytest.raises(ValueError, match="supported derived incident"):
        load_registry(after.snapshot)
    saved = save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    with pytest.raises(ValueError, match="observation count"):
        load_registry(
            saved._replace(
                metadata=replace(saved.metadata, returned_records=2, expected_records=2)
            )
        )
    with pytest.raises(ValueError, match="column set|field|array"):
        load_registry(saved._replace(arrays={}))


@pytest.mark.parametrize("changes", [{"source_namespace": "other"}, {"scope": "other"}])
def test_registry_group_scope_must_bind_the_envelope(registry_inputs, changes):
    store, _, after, registry, _ = registry_inputs
    metadata = replace(after.snapshot.metadata, **changes)
    with pytest.raises(ValueError, match="namespace, scope or fingerprint"):
        bind_registry(registry, metadata)
    with pytest.raises(ValueError, match="namespace, scope or fingerprint"):
        save_registry(registry, store, metadata, "c" * 32)
    assert not (store.snapshots / ("c" * 32)).exists()


def test_registry_fingerprint_policy_must_bind_the_envelope(registry_inputs):
    _, _, after, registry, _ = registry_inputs
    metadata = replace(
        after.snapshot.metadata,
        context=replace(after.snapshot.metadata.context, schema_id="0" * 64),
    )
    with pytest.raises(ValueError, match="fingerprint"):
        bind_registry(registry, metadata)


@pytest.mark.parametrize(
    "variant,message",
    [
        ("identity", "identity or policy"),
        ("policy", "identity or policy"),
        ("removed", "cannot be removed"),
        ("prefix", "unchanged prefix"),
        ("context", "capture context"),
    ],
)
def test_registry_parent_must_be_compatible_and_append_stable(
    registry_inputs, variant, message
):
    store, before, after, registry, _ = registry_inputs
    save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    source = after.snapshot.metadata
    if variant == "identity":
        child = IncidentRegistry("0" * 32, registry.policy)
    elif variant == "policy":
        child = IncidentRegistry(
            registry.registry_id, IncidentPolicy(200, "other-clock")
        )
    elif variant == "removed":
        child = IncidentRegistry(registry.registry_id, registry.policy)
    elif variant == "context":
        child = IncidentRegistry(registry.registry_id, registry.policy)
        source = replace(source, scope="different")
    else:
        next_capture = load_capture(
            scan_fixture(
                SourceConfiguration("local-fixture", FIXTURES),
                store,
                "mutation-v1",
                snapshot_id="e" * 32,
            )
        )
        child = (
            IncidentRegistry(registry.registry_id, registry.policy)
            .register(observations(before, next_capture, registry.policy))
            .registry
        )
    with pytest.raises(ValueError, match=message):
        save_registry(child, store, source, "d" * 32, parent_id="c" * 32)
    assert not (store.snapshots / ("d" * 32)).exists()
