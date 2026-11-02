"""Append-stable incident episodes with exact repeat detection and explicit lateness."""

from array import array
from bisect import bisect_left
from collections.abc import Buffer, Mapping
from enum import IntFlag
import json
from types import MappingProxyType
from typing import NamedTuple

from pipewhy.compare.results import freeze_columns
from pipewhy.lineage.incident_keys import (
    INCIDENT_POLICY,
    IncidentObservations,
    IncidentPolicy,
    _canonical,
    _decode_observation,
    _uint64_text,
)
from pipewhy.model.arrays import IntegerView
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import snapshot_id as validate_registry_id

EPISODE_COLUMNS = (
    "group_key_id",
    "anchor_at_ns",
    "anchor_valid",
    "last_started_at_ns",
    "mergeable",
    "occurrence_count",
)
OBSERVATION_COLUMNS = ("observation_key_id", "timing_key_id", "incident_id", "flags")


class IncidentFlags(IntFlag):
    NEW_EPISODE = 1 << 0
    RECURRENCE = 1 << 1
    REPEATED = 1 << 2
    TIME_UNKNOWN = 1 << 3
    LATE = 1 << 4
    WINDOW_AMBIGUOUS = 1 << 5


class IncidentUpdate(NamedTuple):
    registry: "IncidentRegistry"
    input: IncidentObservations
    columns: Mapping[str, memoryview]


class IncidentRegistry:
    """Return a new registry on register; existing registry snapshots stay unchanged.

    Incident IDs are append positions scoped by registry_id. Full canonical keys
    remain in a flat UTF-8 dictionary. No hash truncation allocates identities.
    This reference allocator scans flat episodes; no scaling claim is made.
    """

    __slots__ = ("_registry_id", "_policy", "_keys", "_episodes", "_observations")

    def __init__(self, registry_id: str, policy: IncidentPolicy):
        validate_registry_id(registry_id)
        if type(policy) is not IncidentPolicy:
            raise TypeError("Incident registry requires an IncidentPolicy")
        self._registry_id, self._policy = registry_id, policy
        self._keys = LabelDictionary()
        self._episodes = {name: array("Q") for name in EPISODE_COLUMNS}
        self._observations = {name: array("Q") for name in OBSERVATION_COLUMNS}

    @property
    def registry_id(self) -> str:
        return self._registry_id

    @property
    def policy(self) -> IncidentPolicy:
        return self._policy

    @property
    def episode_count(self) -> int:
        return len(self._episodes["group_key_id"])

    @property
    def observation_count(self) -> int:
        return len(self._observations["observation_key_id"])

    @property
    def episodes(self) -> Mapping[str, memoryview]:
        return freeze_columns(self._episodes)

    @property
    def observations(self) -> Mapping[str, memoryview]:
        return freeze_columns(self._observations)

    def resolve_key(self, identifier: int) -> str:
        return self._keys.resolve(identifier)

    def key_byte_length(self, identifier: int) -> int:
        return self._keys.encoded_length(identifier)

    def export_arrays(self) -> Mapping[str, memoryview]:
        """Export immutable versioned state suitable for C5 array persistence."""
        metadata = _canonical(
            {
                "schema_version": "1.0",
                "registry_id": self.registry_id,
                "policy": INCIDENT_POLICY,
                "recurrence_window_ns": str(self.policy.recurrence_window_ns),
                "clock_domain": self.policy.clock_domain,
                "late_policy": "separate-late-v1",
            }
        ).encode("utf-8")
        payload, offsets, lengths = self._keys.export_arrays()
        arrays = {
            "metadata": memoryview(metadata),
            "keys_payload": memoryview(bytes(payload)),
            "keys_offsets": memoryview(offsets.tobytes()).cast("Q"),
            "keys_lengths": memoryview(lengths.tobytes()).cast("Q"),
        }
        for prefix, columns in (
            ("episodes_", self._episodes),
            ("events_", self._observations),
        ):
            arrays.update(
                {prefix + name: view for name, view in freeze_columns(columns).items()}
            )
        return MappingProxyType(arrays)

    @classmethod
    def from_arrays(cls, arrays: Mapping[str, Buffer]) -> "IncidentRegistry":
        """Own and validate saved state by replaying every distinct observation.

        Caller aliases remain stable during validation. Replayed assignments, keys,
        episode summaries and metadata must exactly match the supplied state.
        """
        expected = (
            {"metadata", "keys_payload", "keys_offsets", "keys_lengths"}
            | {"episodes_" + name for name in EPISODE_COLUMNS}
            | {"events_" + name for name in OBSERVATION_COLUMNS}
        )
        if set(arrays) != expected:
            raise ValueError("Unsupported incident registry array inventory")
        views = {name: IntegerView(source) for name, source in arrays.items()}
        for name, view in views.items():
            if view.dtype != (
                "uint8" if name in ("metadata", "keys_payload") else "uint64"
            ):
                raise TypeError(
                    "Incident registry requires uint8 bytes and uint64 columns"
                )
        raw = bytes(views["metadata"].buffer)
        metadata = json.loads(raw.decode("utf-8"))
        fields = {
            "schema_version",
            "registry_id",
            "policy",
            "recurrence_window_ns",
            "clock_domain",
            "late_policy",
        }
        if (
            type(metadata) is not dict
            or set(metadata) != fields
            or metadata["schema_version"] != "1.0"
            or metadata["policy"] != INCIDENT_POLICY
            or metadata["late_policy"] != "separate-late-v1"
            or _canonical(metadata).encode("utf-8") != raw
        ):
            raise ValueError("Unsupported/noncanonical incident registry metadata")
        result = cls(
            metadata["registry_id"],
            IncidentPolicy(
                _uint64_text(metadata["recurrence_window_ns"]), metadata["clock_domain"]
            ),
        )
        keys = LabelDictionary.from_arrays(
            *(
                views[name].buffer
                for name in ("keys_payload", "keys_offsets", "keys_lengths")
            )
        )
        for prefix, names in (
            ("episodes_", EPISODE_COLUMNS),
            ("events_", OBSERVATION_COLUMNS),
        ):
            if len({views[prefix + name].length for name in names}) != 1:
                raise ValueError("Incident registry table columns must align")
        count = views["events_incident_id"].length
        for row in range(count):
            key_id, timing_id = (
                views["events_observation_key_id"].buffer[row],
                views["events_timing_key_id"].buffer[row],
            )
            if key_id >= len(keys) or timing_id >= len(keys):
                raise ValueError("Incident event key reference exceeds dictionary")
            observation, timing = keys.resolve(key_id), keys.resolve(timing_id)
            group, start, finish, compatible, mergeable = _decode_observation(
                observation, timing, result.policy
            )
            incident, position, flags = result._append(
                group, observation, timing, start, finish, compatible, mergeable
            )
            if (
                position != row
                or incident != views["events_incident_id"].buffer[row]
                or flags != views["events_flags"].buffer[row]
            ):
                raise ValueError(
                    "Incident registry event assignment differs from replay"
                )
        exported = result.export_arrays()
        if any(
            bytes(exported[name]) != views[name].buffer.tobytes() for name in expected
        ):
            raise ValueError("Incident registry summaries/keys differ from replay")
        return result

    def _clone(self):
        result = IncidentRegistry(self.registry_id, self.policy)
        result._keys = LabelDictionary.from_arrays(*self._keys.export_arrays())
        result._episodes = {
            name: array("Q", values) for name, values in self._episodes.items()
        }
        result._observations = {
            name: array("Q", values) for name, values in self._observations.items()
        }
        return result

    def _append(self, group, observation, timing, start, finish, compatible, mergeable):
        group_id = self._keys.intern(group)
        observation_id = self._keys.intern(observation)
        timing_id = self._keys.intern(timing)
        observations, episodes = self._observations, self._episodes
        # Prefix-separated observation keys are first interned only when appended;
        # their dictionary IDs therefore increase with observation row positions.
        position = bisect_left(observations["observation_key_id"], observation_id)
        if (
            position < self.observation_count
            and observations["observation_key_id"][position] == observation_id
        ):
            if observations["timing_key_id"][position] != timing_id:
                raise ValueError(
                    "Repeated incident observation has conflicting timing metadata"
                )
            qualifiers = observations["flags"][position] & (
                IncidentFlags.TIME_UNKNOWN
                | IncidentFlags.LATE
                | IncidentFlags.WINDOW_AMBIGUOUS
            )
            return (
                observations["incident_id"][position],
                position,
                qualifiers | IncidentFlags.REPEATED,
            )
        if self.observation_count >= NULL_ID:
            raise OverflowError("Incident observation IDs exceed uint64 capacity")
        matching = array(
            "Q",
            (
                row
                for row, identifier in enumerate(episodes["group_key_id"])
                if identifier == group_id
            ),
        )
        latest = max(
            (
                episodes["last_started_at_ns"][row]
                for row in matching
                if episodes["anchor_valid"][row]
            ),
            default=None,
        )
        late = compatible and latest is not None and start < latest
        incident_id = NULL_ID
        if mergeable and not late:
            for row in matching:
                anchor = episodes["anchor_at_ns"][row]
                if (
                    episodes["mergeable"][row]
                    and anchor <= start
                    and finish - anchor < self.policy.recurrence_window_ns
                ):
                    incident_id = row
                    break
        qualifiers = IncidentFlags(0)
        if not compatible:
            qualifiers |= IncidentFlags.TIME_UNKNOWN
        elif not mergeable:
            qualifiers |= IncidentFlags.WINDOW_AMBIGUOUS
        if late:
            qualifiers |= IncidentFlags.LATE
        if incident_id == NULL_ID:
            incident_id = self.episode_count
            for name, value in zip(
                episodes,
                (
                    group_id,
                    start if compatible else 0,
                    int(compatible),
                    start if compatible else 0,
                    int(mergeable and not late),
                    1,
                ),
                strict=True,
            ):
                episodes[name].append(value)
            flags = IncidentFlags.NEW_EPISODE | qualifiers
        else:
            episodes["last_started_at_ns"][incident_id] = start
            episodes["occurrence_count"][incident_id] += 1
            flags = IncidentFlags.RECURRENCE | qualifiers
        observation_index = self.observation_count
        for name, value in zip(
            observations, (observation_id, timing_id, incident_id, flags), strict=True
        ):
            observations[name].append(value)
        return incident_id, observation_index, flags

    def register(self, source: IncidentObservations) -> IncidentUpdate:
        """Deduplicate exact evidence and append known recurrence without reanchoring.

        A late start (before this group's latest known start) gets a separate episode.
        Unknown clocks and overly wide intervals cannot merge temporally. Timing
        conflicts on an exact repeat fail without changing this registry.
        """
        if type(source) is not IncidentObservations:
            raise TypeError("Incident registration requires IncidentObservations")
        if source.policy != self.policy:
            raise ValueError("Incident policy/configuration differs from this registry")
        result = self._clone()
        columns = {
            name: array("Q")
            for name in ("candidate_index", "incident_id", "observation_index", "flags")
        }
        for row, candidate in enumerate(source.columns["candidate_index"]):
            incident, observation, flags = result._append(
                *(
                    source.resolve_key(source.columns[name][row])
                    for name in ("group_key_id", "observation_key_id", "timing_key_id")
                ),
                *(
                    source.columns[name][row]
                    for name in (
                        "started_at_ns",
                        "finished_at_ns",
                        "clock_compatible",
                        "mergeable",
                    )
                ),
            )
            for name, value in zip(
                columns, (candidate, incident, observation, flags), strict=True
            ):
                columns[name].append(value)
        return IncidentUpdate(result, source, freeze_columns(columns))
