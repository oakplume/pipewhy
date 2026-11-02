"""Reconcile full-scope counts without treating unknown or absent inputs as tested."""

from array import array
from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import asdict
from enum import IntEnum
import json
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, Reason
from pipewhy.compare.drill import Availability
from pipewhy.compare.results import ComparisonResult, Status, freeze_columns
from pipewhy.lineage.graph import LineageContext, Relation
from pipewhy.lineage.impact import ImpactFlags, ImpactResult
from pipewhy.lineage.incident_keys import IncidentPolicy
from pipewhy.lineage.incidents import IncidentRegistry
from pipewhy.model.tables import NULL_ID
from pipewhy.query.paging import (
    QUERY_SCHEMA_VERSION,
    QueryReason,
    content_identity,
    page_window,
    query_identity,
)


class IntegrityMetric(IntEnum):
    SAME = 0
    CHANGED = 1
    ADDED = 2
    REMOVED = 3
    UNKNOWN = 4
    INCOMPARABLE = 5
    CONTENT_COMPARABLE = 6
    CONTENT_SAME = 7
    CONTENT_CHANGED = 8
    CONTENT_UNTESTED = 9
    INCIDENT_EPISODES = 10
    INCIDENT_OBSERVATIONS = 11
    POTENTIAL_IMPACT = 12
    OBSERVED_IMPACT = 13
    IMPACT_WITHOUT_OBSERVATION = 14


class MetricReason(IntEnum):
    NONE = 0
    SOURCE_NOT_SUPPLIED = 1
    OBSERVATIONS_NOT_SUPPLIED = 2


class IntegrityPage(NamedTuple):
    before: ComparisonContext
    after: ComparisonContext
    scope_status: Status
    scope_reason: Reason
    resolution: str
    comparison_scope_row_count: int
    registry_id: str | None
    registry_policy: IncidentPolicy | None
    registry_scope_episode_count: int | None
    registry_scope_observation_count: int | None
    impact_graph: LineageContext | None
    impact_relations: tuple[Relation, ...]
    impact_include_starts: bool | None
    impact_start_ids: memoryview
    impact_scope_start_count: int
    start_limit: int
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    metric_names: tuple[str, ...]
    metric_units: tuple[str, ...]
    total_count: int
    start: int
    limit: int
    next_cursor: str | None
    query_id: str

    @property
    def schema_version(self) -> str:
        return QUERY_SCHEMA_VERSION

    @property
    def family(self) -> str:
        return "integrity"

    @property
    def returned_count(self) -> int:
        return len(self.columns["metric_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None

    @property
    def impact_starts_truncated(self) -> bool:
        return len(self.impact_start_ids) < self.impact_scope_start_count


def _incident_counts(result, registry):
    episodes = bytearray(registry.episode_count)
    count = 0
    identifiers = result.columns["artifact_id"]
    context = result.after
    expected_policy = [
        context.algorithm_id,
        context.fingerprint.profile_id,
        context.fingerprint.schema_id,
        str(context.fingerprint.mode),
    ]
    stored = registry.observations
    for row, key_id in enumerate(stored["observation_key_id"]):
        observation = json.loads(registry.resolve_key(key_id))
        group = json.loads(observation[1])
        if (
            group[3:5] != [context.source_namespace, context.scope]
            or group[7:] != expected_policy
            or observation[2:4] != [result.before.snapshot_id, context.snapshot_id]
        ):
            continue
        identifier = int(group[5])
        position = bisect_left(identifiers, identifier)
        if position == len(identifiers) or identifiers[position] != identifier:
            continue
        episodes[stored["incident_id"][row]] = 1
        count += 1
    return sum(episodes), count


def _impact_identity(result, selected):
    if selected is None:
        return None
    if type(selected) is not ImpactResult:
        raise TypeError("Integrity impact requires an ImpactResult or None")
    if (
        selected.graph.source_namespace != result.after.source_namespace
        or selected.graph.scope != result.after.scope
        or (
            selected.graph.snapshot_id is not None
            and selected.graph.snapshot_id != result.after.snapshot_id
        )
        or (
            selected.divergence is not None and selected.divergence.comparison != result
        )
    ):
        raise ValueError("Integrity impact does not bind this comparison scope/content")
    return content_identity(
        {
            "family": "integrity-impact-source-v1",
            "graph": asdict(selected.graph),
            "relations": list(selected.relations),
            "include_starts": selected.include_starts,
            "observations_supplied": selected.divergence is not None,
        },
        {**selected.columns, "start_ids": selected.start_ids},
    )


def integrity_query(
    result: ComparisonResult,
    *,
    registry: IncidentRegistry | None = None,
    impact_result: ImpactResult | None = None,
    limit: int = 1000,
    cursor: str | None = None,
    start_limit: int = 1000,
) -> IntegrityPage:
    """Count the full captured comparison scope, independently of metric pagination.

    Registry counts select matching snapshot pairs, namespace, scope, fingerprint
    policies and represented artifact IDs. They count evidence observations and
    their touched episodes, never proven physical corruption events.
    """
    if type(result) is not ComparisonResult:
        raise TypeError("Integrity queries require a ComparisonResult")
    if registry is not None and type(registry) is not IncidentRegistry:
        raise TypeError("Integrity incidents require an IncidentRegistry or None")
    if type(start_limit) is not int or not 1 <= start_limit <= 100000:
        raise ValueError("Integrity start_limit must be from 1 through 100000")
    impact_identity = _impact_identity(result, impact_result)
    registry_identity = (
        content_identity({"family": "integrity-registry-v1"}, registry.export_arrays())
        if registry is not None
        else None
    )
    source_id = content_identity(
        {
            "family": "integrity-source-v1",
            "before": asdict(result.before),
            "after": asdict(result.after),
            "scope_status": int(result.overall),
            "scope_reason": int(result.reason),
            "resolution": result.resolution,
            "registry": registry_identity,
            "impact": impact_identity,
        },
        result.columns,
    )
    query_id = query_identity(
        source_id,
        {
            "family": "integrity",
            "order": "metric_id:ascending",
            "limit": limit,
            "start_limit": start_limit,
        },
    )
    values = array("Q", [0]) * len(IntegrityMetric)
    for status, reason, level in zip(
        result.columns["status"],
        result.columns["reason"],
        result.columns["level"],
        strict=True,
    ):
        values[status] += 1
        if level != 0 and status == Status.SAME and reason == Reason.NONE:
            values[IntegrityMetric.CONTENT_SAME] += 1
        elif level != 0 and status == Status.CHANGED and reason == Reason.VALUE_CHANGED:
            values[IntegrityMetric.CONTENT_CHANGED] += 1
    comparable = (
        values[IntegrityMetric.CONTENT_SAME] + values[IntegrityMetric.CONTENT_CHANGED]
    )
    total_rows = len(result.columns["artifact_id"])
    values[IntegrityMetric.CONTENT_COMPARABLE] = comparable
    values[IntegrityMetric.CONTENT_UNTESTED] = total_rows - comparable
    available = bytearray([1]) * len(IntegrityMetric)
    reasons = bytearray(len(IntegrityMetric))
    for metric in (
        IntegrityMetric.INCIDENT_EPISODES,
        IntegrityMetric.INCIDENT_OBSERVATIONS,
    ):
        if registry is None:
            available[metric], reasons[metric] = 0, MetricReason.SOURCE_NOT_SUPPLIED
    if registry is not None:
        episodes, observations = _incident_counts(result, registry)
        values[IntegrityMetric.INCIDENT_EPISODES] = episodes
        values[IntegrityMetric.INCIDENT_OBSERVATIONS] = observations
    for metric in (
        IntegrityMetric.POTENTIAL_IMPACT,
        IntegrityMetric.OBSERVED_IMPACT,
        IntegrityMetric.IMPACT_WITHOUT_OBSERVATION,
    ):
        if impact_result is None:
            available[metric], reasons[metric] = 0, MetricReason.SOURCE_NOT_SUPPLIED
    if impact_result is not None:
        values[IntegrityMetric.POTENTIAL_IMPACT] = impact_result.potential_count
        values[IntegrityMetric.IMPACT_WITHOUT_OBSERVATION] = sum(
            bool(flags & ImpactFlags.WITHOUT_OBSERVATION_ROW)
            for flags in impact_result.columns["flags"]
        )
        if impact_result.divergence is None:
            available[IntegrityMetric.OBSERVED_IMPACT] = 0
            reasons[IntegrityMetric.OBSERVED_IMPACT] = (
                MetricReason.OBSERVATIONS_NOT_SUPPLIED
            )
        else:
            values[IntegrityMetric.OBSERVED_IMPACT] = (
                impact_result.observed_changed_count
            )
    window = page_window(query_id, len(IntegrityMetric), limit=limit, cursor=cursor)
    selected = tuple(IntegrityMetric(i) for i in range(window.start, window.stop))
    denominators = array("Q", [total_rows]) * 10
    denominators[IntegrityMetric.CONTENT_SAME] = comparable
    denominators[IntegrityMetric.CONTENT_CHANGED] = comparable
    denominators.extend([NULL_ID] * 5)
    columns = freeze_columns(
        {
            "metric_id": array("B", selected),
            "value": array("Q", (values[i] for i in selected)),
            "denominator": array("Q", (denominators[i] for i in selected)),
            "available": array("B", (available[i] for i in selected)),
            "reason": array("B", (reasons[i] for i in selected)),
        }
    )
    return IntegrityPage(
        result.before,
        result.after,
        result.overall,
        result.reason,
        result.resolution,
        total_rows,
        registry.registry_id if registry is not None else None,
        registry.policy if registry is not None else None,
        registry.episode_count if registry is not None else None,
        registry.observation_count if registry is not None else None,
        impact_result.graph if impact_result is not None else None,
        impact_result.relations if impact_result is not None else (),
        impact_result.include_starts if impact_result is not None else None,
        (
            memoryview(impact_result.start_ids[:start_limit].tobytes()).cast("Q")
            if impact_result is not None
            else memoryview(b"").cast("Q")
        ),
        len(impact_result.start_ids) if impact_result is not None else 0,
        start_limit,
        Availability.AVAILABLE,
        QueryReason.NONE,
        columns,
        tuple(metric.name for metric in selected),
        tuple(
            (
                "episode"
                if metric is IntegrityMetric.INCIDENT_EPISODES
                else (
                    "observation"
                    if metric is IntegrityMetric.INCIDENT_OBSERVATIONS
                    else "artifact"
                )
            )
            for metric in selected
        ),
        len(IntegrityMetric),
        window.start,
        limit,
        window.next_cursor,
        query_id,
    )
