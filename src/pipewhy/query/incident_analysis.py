"""Select captured divergence explanations by full durable observation identity."""

from array import array
from collections.abc import Mapping
from dataclasses import asdict
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, Reason
from pipewhy.compare.drill import Availability
from pipewhy.compare.results import Status, freeze_columns
from pipewhy.lineage.checks import EdgeCheck
from pipewhy.lineage.graph import LineageContext
from pipewhy.lineage.incident_keys import (
    IncidentObservations,
    IncidentPolicy,
    incident_observations,
)
from pipewhy.lineage.timing import RankingStatus
from pipewhy.model.tables import NULL_ID
from pipewhy.query.names import SelectedNames
from pipewhy.query.paging import QueryReason, content_identity


class IncidentAnalysis(NamedTuple):
    observation_index: int
    graph: LineageContext
    before: ComparisonContext
    after: ComparisonContext
    scope_status: Status
    scope_reason: Reason
    resolution: str
    candidate: Mapping[str, memoryview]
    comparison: Mapping[str, memoryview]
    timing: Mapping[str, memoryview]
    clock_domain: str | None
    ranking_status: RankingStatus
    scope_candidate_count: int
    scope_earliest_count: int
    supports: Mapping[str, memoryview]
    checks: tuple[EdgeCheck, ...]
    support_total_count: int

    @property
    def supports_truncated(self) -> bool:
        return len(self.checks) < self.support_total_count


class IncidentAnalysisSelection(NamedTuple):
    availability: Availability
    reason: QueryReason
    items: tuple[IncidentAnalysis, ...]
    missing_observation_indices: memoryview
    support_count: int
    support_total_count: int

    @property
    def supports_truncated(self) -> bool:
        return self.support_count < self.support_total_count


def bind_analysis(sources: tuple[IncidentObservations, ...], policy: IncidentPolicy):
    if type(sources) is not tuple or any(
        type(source) is not IncidentObservations for source in sources
    ):
        raise TypeError(
            "Incident analysis sources require an IncidentObservations tuple"
        )
    lookup: dict[str, tuple[IncidentObservations, int, str]] = {}
    identities = []
    for source in sources:
        if source.policy != policy:
            raise ValueError("Incident analysis policy differs from this registry")
        canonical = incident_observations(source.ranking, policy)
        if source.columns != canonical.columns or source.keys != canonical.keys:
            raise ValueError(
                "Incident analysis references differ from captured ranking"
            )
        ranking = source.ranking
        divergence = ranking.divergence
        comparison = divergence.comparison
        columns = {
            prefix + name: values
            for prefix, table in (
                ("incident_", source.columns),
                ("candidate_", divergence.candidates),
                ("support_", divergence.supports),
                ("comparison_", comparison.columns),
                ("timing_", ranking.columns),
            )
            for name, values in table.items()
        }
        columns.update(
            {
                "keys_payload": source.keys[0],
                "keys_offsets": source.keys[1],
                "keys_lengths": source.keys[2],
                "earliest_candidate_indices": ranking.earliest_candidate_indices,
            }
        )
        identities.append(
            content_identity(
                {
                    "family": "incident-analysis-source-v1",
                    "policy": asdict(policy),
                    "graph": asdict(divergence.graph),
                    "before": asdict(comparison.before),
                    "after": asdict(comparison.after),
                    "scope_status": int(comparison.overall),
                    "scope_reason": int(comparison.reason),
                    "resolution": comparison.resolution,
                    "check_metadata": [
                        {
                            **check._asdict(),
                            "graph": asdict(check.graph),
                            "data": asdict(check.data),
                            "evidence": (
                                asdict(check.evidence)
                                if check.evidence is not None
                                else None
                            ),
                        }
                        for check in divergence.checks
                    ],
                    "ranking_status": int(ranking.status),
                    "clock_domains": (
                        ranking.windows.clock_domains
                        if ranking.windows is not None
                        else ()
                    ),
                },
                columns,
            )
        )
        for row, identifier in enumerate(source.columns["observation_key_id"]):
            key = source.resolve_key(identifier)
            if key in lookup:
                raise ValueError(
                    "Incident analysis supplies duplicate observation identity"
                )
            lookup[key] = (
                source,
                row,
                source.resolve_key(source.columns["timing_key_id"][row]),
            )
    return lookup, sorted(identities)


def _rows(columns, indices):
    return freeze_columns(
        {
            name: array(
                "B" if values.itemsize == 1 else "Q", (values[i] for i in indices)
            )
            for name, values in columns.items()
        }
    )


def select_analysis(
    events: Mapping[str, memoryview],
    keys: SelectedNames,
    lookup: dict[str, tuple[IncidentObservations, int, str]],
    *,
    supplied: bool,
    support_limit: int,
    availability: Availability,
    reason: QueryReason,
) -> IncidentAnalysisSelection:
    missing = array("Q")
    selected = []
    support_count = support_total = 0
    for row, observation_index in enumerate(events["observation_index"]):
        match = lookup.get(keys.resolve(events["observation_key_id"][row]))
        if match is None:
            missing.append(observation_index)
            continue
        source, source_row, timing_key = match
        if timing_key != keys.resolve(events["timing_key_id"][row]):
            raise ValueError(
                "Incident analysis timing conflicts with registered observation"
            )
        ranking = source.ranking
        divergence = ranking.divergence
        candidate = source.columns["candidate_index"][source_row]
        comparison_row = divergence.candidates["comparison_index"][candidate]
        supports = array(
            "Q",
            (
                i
                for i, index in enumerate(divergence.supports["candidate_index"])
                if index == candidate
            ),
        )
        # Delivery order cannot decide which support survives a bounded prefix.
        supports = array(
            "Q",
            sorted(
                supports,
                key=lambda i: (
                    divergence.checks[divergence.supports["check_index"][i]].edge_id,
                    divergence.supports["endpoint"][i],
                ),
            ),
        )
        bounded = supports[: support_limit - support_count]
        checks = tuple(
            divergence.checks[divergence.supports["check_index"][i]] for i in bounded
        )
        clock = ranking.columns["clock_id"][candidate]
        comparison = divergence.comparison
        selected.append(
            IncidentAnalysis(
                observation_index,
                divergence.graph,
                comparison.before,
                comparison.after,
                comparison.overall,
                comparison.reason,
                comparison.resolution,
                _rows(divergence.candidates, (candidate,)),
                _rows(comparison.columns, (comparison_row,)),
                _rows(ranking.columns, (candidate,)),
                (
                    ranking.windows.clock_domains[clock]
                    if ranking.windows is not None and clock != NULL_ID
                    else None
                ),
                ranking.status,
                len(divergence.candidates["artifact_id"]),
                len(ranking.earliest_candidate_indices),
                _rows(divergence.supports, bounded),
                checks,
                len(supports),
            )
        )
        support_count += len(bounded)
        support_total += len(supports)
    if availability is Availability.AVAILABLE:
        availability, reason = (
            (Availability.UNAVAILABLE, QueryReason.REFERENCE_EVIDENCE_NOT_SUPPLIED)
            if not supplied or missing
            else (Availability.AVAILABLE, QueryReason.NONE)
        )
    return IncidentAnalysisSelection(
        availability,
        reason,
        tuple(selected),
        memoryview(missing.tobytes()).cast("Q"),
        support_count,
        support_total,
    )
