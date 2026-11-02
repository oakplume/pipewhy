"""Scope-bound incident state in immutable C5 snapshots."""

import json
from time import time_ns

from pipewhy.fingerprint.records import ALGORITHM_ID
from pipewhy.lineage.incidents import IncidentRegistry
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from pipewhy.snapshots.store import Snapshot

REGISTRY_VERSION = "incident-registry-v1"
REGISTRY_CONSISTENCY = "immutable-derived-registry"


def bind_registry(registry: IncidentRegistry, metadata: SnapshotMetadata) -> None:
    """This CLI envelope holds one namespace/scope/fingerprint policy per registry."""
    expected = [
        ALGORITHM_ID,
        metadata.context.profile_id,
        metadata.context.schema_id,
        str(metadata.context.mode),
    ]
    episodes = registry.episodes
    for identifier in episodes["group_key_id"]:
        group = json.loads(registry.resolve_key(identifier))
        if (
            group[3:5] != [metadata.source_namespace, metadata.scope]
            or group[7:] != expected
        ):
            raise ValueError(
                "Registry observations differ from captured namespace, scope or fingerprint policy"
            )


def load_registry(snapshot: Snapshot) -> IncidentRegistry:
    metadata, arrays = snapshot
    if (
        metadata.source_version != REGISTRY_VERSION
        or metadata.source_consistency != REGISTRY_CONSISTENCY
        or metadata.resolution != "dataset"
        or metadata.coverage != "COMPLETE"
    ):
        raise ValueError("Snapshot is not a supported derived incident registry")
    registry = IncidentRegistry.from_arrays(arrays)
    if metadata.returned_records != registry.observation_count:
        raise ValueError("Registry observation count disagrees with snapshot metadata")
    bind_registry(registry, metadata)
    return registry


def save_registry(
    registry: IncidentRegistry,
    store: LocalSnapshotStore,
    source: SnapshotMetadata,
    identifier: str,
    *,
    parent_id: str | None = None,
) -> Snapshot:
    bind_registry(registry, source)
    if parent_id is not None:
        parent_snapshot = store.open(parent_id)
        if (
            parent_snapshot.metadata.source_namespace,
            parent_snapshot.metadata.scope,
            parent_snapshot.metadata.context,
        ) != (source.source_namespace, source.scope, source.context):
            raise ValueError("Registry parent capture context differs")
        parent = load_registry(parent_snapshot)
        if (
            parent.registry_id != registry.registry_id
            or parent.policy != registry.policy
        ):
            raise ValueError("Registry parent identity or policy differs")
        old, current = parent.observations, registry.observations
        if parent.observation_count > registry.observation_count:
            raise ValueError("Registry parent observations cannot be removed")
        for row in range(parent.observation_count):
            if any(
                parent.resolve_key(old[name][row])
                != registry.resolve_key(current[name][row])
                for name in ("observation_key_id", "timing_key_id")
            ) or any(
                old[name][row] != current[name][row]
                for name in ("incident_id", "flags")
            ):
                raise ValueError(
                    "Registry parent observations must remain an unchanged prefix"
                )
    stamp = time_ns()
    metadata = SnapshotMetadata(
        identifier,
        source.source_namespace,
        REGISTRY_VERSION,
        REGISTRY_CONSISTENCY,
        source.scope,
        stamp,
        stamp,
        source.context,
        "dataset",
        "COMPLETE",
        registry.observation_count,
        registry.observation_count,
        parent_id=parent_id,
    )
    return store.publish(metadata, registry.export_arrays())
