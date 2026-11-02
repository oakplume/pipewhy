"""Canonical full incident identities before registry allocation or recurrence."""

from array import array
from collections.abc import Mapping
from dataclasses import dataclass
import json
from typing import NamedTuple

from pipewhy.compare.results import freeze_columns
from pipewhy.compare.context import SUPPORTED_PROFILES
from pipewhy.fingerprint.records import ALGORITHM_ID, FingerprintContext
from pipewhy.lineage.timing import EarliestResult
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import snapshot_id

INCIDENT_POLICY = "anchored-window-v1"


@dataclass(frozen=True)
class IncidentPolicy:
    recurrence_window_ns: int
    clock_domain: str

    def __post_init__(self):
        if (
            type(self.recurrence_window_ns) is not int
            or not 1 <= self.recurrence_window_ns <= NULL_ID
        ):
            raise ValueError("Incident recurrence_window_ns must be a positive uint64")
        if type(self.clock_domain) is not str or not self.clock_domain:
            raise ValueError(
                "Incident clock_domain must be an explicit nonempty identity"
            )
        self.clock_domain.encode("utf-8")


class IncidentObservations(NamedTuple):
    policy: IncidentPolicy
    ranking: EarliestResult
    columns: Mapping[str, memoryview]
    keys: tuple[memoryview, memoryview, memoryview]

    def resolve_key(self, identifier: int) -> str:
        payload, offsets, lengths = self.keys
        if type(identifier) is not int or not 0 <= identifier < len(offsets):
            raise KeyError(identifier)
        start = offsets[identifier]
        return bytes(payload[start : start + lengths[identifier]]).decode("utf-8")


def _canonical(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _uint64_text(value, *, sentinel=True):
    if (
        type(value) is not str
        or not 1 <= len(value) <= 20
        or not value.isascii()
        or not value.isdecimal()
    ):
        raise ValueError("Incident references require canonical uint64 decimal strings")
    number = int(value)
    if str(number) != value or number > NULL_ID or (not sentinel and number == NULL_ID):
        raise ValueError("Incident reference is not a canonical permitted uint64")
    return number


def _key_array(text, size):
    value = json.loads(text)
    if type(value) is not list or len(value) != size or _canonical(value) != text:
        raise ValueError("Incident keys require canonical versioned JSON arrays")
    return value


def _decode_observation(observation, timing, policy):
    value = _key_array(observation, 8)
    if (
        any(type(item) is not str for item in value[:7])
        or type(value[7]) is not list
        or value[0] != "observed-divergence-v1"
        or not value[6]
    ):
        raise ValueError("Unsupported incident observation identity")
    group = _key_array(value[1], 11)
    if (
        any(type(item) is not str for item in group)
        or group[:3]
        != [INCIDENT_POLICY, str(policy.recurrence_window_ns), policy.clock_domain]
        or not group[3]
        or not group[4]
        or group[6] != "DIRECT_CONTENT_CHANGE"
    ):
        raise ValueError("Incident group differs from its supported policy/context")
    artifact = _uint64_text(group[5], sentinel=False)
    if group[7] != ALGORITHM_ID or group[8] not in SUPPORTED_PROFILES:
        raise ValueError("Incident group uses unsupported fingerprint policies")
    FingerprintContext(group[9], group[8], group[10])
    for identifier in value[2:4]:
        snapshot_id(identifier)
    for identifier in value[4:6]:
        _uint64_text(identifier, sentinel=False)
    previous = None
    previous_reference = None
    for reference in value[7]:
        if (
            type(reference) is not list
            or len(reference) != 6
            or type(reference[5]) is not int
            or reference[5] not in (0, 1)
        ):
            raise ValueError("Malformed incident support reference")
        numbers = [
            _uint64_text(item, sentinel=index == 4)
            for index, item in enumerate(reference[:5])
        ]
        ordering = (numbers[0], reference[5])
        if numbers[1 + reference[5]] != artifact or (
            previous is not None and ordering <= previous
        ):
            raise ValueError(
                "Incident supports must be sorted unique endpoint references"
            )
        if (
            previous is not None
            and previous[0] == ordering[0]
            and reference[:5] != previous_reference
        ):
            raise ValueError("Incident support edge references conflict")
        previous, previous_reference = ordering, reference[:5]
    window = _key_array(timing, 5)
    if (
        window[0] != "observation-window-v1"
        or type(window[1]) is not int
        or window[1] not in (0, 1)
        or (window[2] is not None and (type(window[2]) is not str or not window[2]))
    ):
        raise ValueError("Unsupported incident timing identity")
    start, finish = (_uint64_text(item) for item in window[3:])
    valid, domain = window[1:3]
    if (not valid and (start != 0 or finish != 0 or domain is not None)) or (
        valid and start > finish
    ):
        raise ValueError("Incident timing endpoints/validity are inconsistent")
    compatible = bool(valid and domain == policy.clock_domain)
    return (
        value[1],
        start,
        finish,
        compatible,
        compatible and finish - start < policy.recurrence_window_ns,
    )


def incident_observations(
    ranking: EarliestResult, policy: IncidentPolicy
) -> IncidentObservations:
    """Build full canonical grouping/observation keys; local key IDs are not incident IDs.

    Only a complete data interval in the configured clock, shorter than the explicit
    recurrence window, can participate in temporal grouping. Unknown/wide windows
    still retain exact observation and timing identities for repeat-scan detection.
    """
    if type(ranking) is not EarliestResult or type(policy) is not IncidentPolicy:
        raise TypeError(
            "Incident observations require EarliestResult and IncidentPolicy"
        )
    divergence = ranking.divergence
    comparison = divergence.comparison
    context = comparison.after
    supports = divergence.supports
    order = array(
        "Q",
        sorted(
            range(len(supports["candidate_index"])),
            key=lambda row: (
                supports["candidate_index"][row],
                divergence.checks[supports["check_index"][row]].edge_id,
                supports["endpoint"][row],
            ),
        ),
    )
    keys = LabelDictionary()
    columns = {
        name: array("Q")
        for name in (
            "candidate_index",
            "group_key_id",
            "observation_key_id",
            "timing_key_id",
            "started_at_ns",
            "finished_at_ns",
            "time_valid",
            "clock_compatible",
            "mergeable",
        )
    }
    cursor = 0
    for candidate, comparison_row in enumerate(
        divergence.candidates["comparison_index"]
    ):
        group = _canonical(
            [
                INCIDENT_POLICY,
                str(policy.recurrence_window_ns),
                policy.clock_domain,
                context.source_namespace,
                context.scope,
                str(comparison.columns["artifact_id"][comparison_row]),
                "DIRECT_CONTENT_CHANGE",
                context.algorithm_id,
                context.fingerprint.profile_id,
                context.fingerprint.schema_id,
                str(context.fingerprint.mode),
            ]
        )
        references = []
        while (
            cursor < len(order)
            and supports["candidate_index"][order[cursor]] == candidate
        ):
            row = order[cursor]
            check = divergence.checks[supports["check_index"][row]]
            references.append(
                [
                    str(check.edge_id),
                    str(check.source_id),
                    str(check.target_id),
                    str(check.evidence_id),
                    str(check.transform_id),
                    int(supports["endpoint"][row]),
                ]
            )
            cursor += 1
        observation = _canonical(
            [
                "observed-divergence-v1",
                group,
                comparison.before.snapshot_id,
                context.snapshot_id,
                str(comparison.columns["before_observation_id"][comparison_row]),
                str(comparison.columns["after_observation_id"][comparison_row]),
                divergence.graph.source_version,
                references,
            ]
        )
        start, finish, valid, clock = (
            ranking.columns[name][candidate]
            for name in ("started_at_ns", "finished_at_ns", "time_valid", "clock_id")
        )
        domain = (
            ranking.windows.clock_domains[clock]
            if ranking.windows is not None and clock != NULL_ID
            else None
        )
        compatible = bool(valid and domain == policy.clock_domain)
        mergeable = compatible and finish - start < policy.recurrence_window_ns
        timing = _canonical(
            ["observation-window-v1", int(valid), domain, str(start), str(finish)]
        )
        for name, value in zip(
            columns,
            (
                candidate,
                keys.intern(group),
                keys.intern(observation),
                keys.intern(timing),
                start,
                finish,
                valid,
                int(compatible),
                int(mergeable),
            ),
            strict=True,
        ):
            columns[name].append(value)
    payload, offsets, lengths = keys.export_arrays()
    owned_keys = (
        memoryview(bytes(payload)),
        memoryview(offsets.tobytes()).cast("Q"),
        memoryview(lengths.tobytes()).cast("Q"),
    )
    return IncidentObservations(policy, ranking, freeze_columns(columns), owned_keys)
