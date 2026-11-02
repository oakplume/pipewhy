"""Page immutable registry grouping state and complete observation references."""

from array import array
from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from enum import StrEnum
import json
from typing import NamedTuple

from pipewhy.compare.drill import Availability
from pipewhy.compare.results import freeze_columns
from pipewhy.lineage.incident_keys import IncidentObservations, IncidentPolicy
from pipewhy.lineage.incidents import IncidentRegistry
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID
from pipewhy.query.names import SelectedNames, empty_names, select_text
from pipewhy.query.incident_analysis import (
    IncidentAnalysisSelection,
    bind_analysis,
    select_analysis,
)
from pipewhy.query.paging import (
    QUERY_SCHEMA_VERSION,
    QueryReason,
    content_identity,
    page_window,
    query_identity,
)


class IncidentView(StrEnum):
    EPISODES = "episodes"
    OBSERVATIONS = "observations"


@dataclass(frozen=True)
class IncidentFilter:
    incident_id: int | None = None
    source_namespace: str | None = None
    scope: str | None = None
    artifact_id: int | None = None

    def __post_init__(self):
        for value, label in (
            (self.incident_id, "Incident selection"),
            (self.artifact_id, "Incident artifact"),
        ):
            if value is not None:
                require_id(value, label)
        for value in (self.source_namespace, self.scope):
            if value is not None:
                if type(value) is not str or not value:
                    raise ValueError(
                        "Incident namespace/scope filters require nonempty strings"
                    )
                value.encode("utf-8")
        if (self.scope is not None and self.source_namespace is None) or (
            self.artifact_id is not None
            and (self.source_namespace is None or self.scope is None)
        ):
            raise ValueError(
                "Incident artifact/scope selection requires its namespace and scope"
            )


class IncidentPage(NamedTuple):
    registry_id: str
    policy: IncidentPolicy
    selector: IncidentFilter
    view: IncidentView
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    events: Mapping[str, memoryview]
    keys: SelectedNames
    scope_episode_count: int
    scope_observation_count: int
    total_count: int
    start: int
    limit: int
    event_limit: int
    event_total_count: int
    events_truncated: bool
    max_key_bytes: int
    analysis: IncidentAnalysisSelection
    support_limit: int
    next_cursor: str | None
    query_id: str

    @property
    def schema_version(self) -> str:
        return QUERY_SCHEMA_VERSION

    @property
    def family(self) -> str:
        return "incident"

    @property
    def returned_count(self) -> int:
        return len(self.columns["incident_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None

    @property
    def analysis_availability(self) -> Availability:
        return self.analysis.availability

    @property
    def analysis_reason(self) -> QueryReason:
        return self.analysis.reason


def _matching(registry, episodes, selector):
    matched = array("Q")
    for incident in range(registry.episode_count):
        if selector.incident_id is not None and incident != selector.incident_id:
            continue
        if selector.source_namespace is not None:
            group = json.loads(registry.resolve_key(episodes["group_key_id"][incident]))
            if (
                group[3] != selector.source_namespace
                or (selector.scope is not None and group[4] != selector.scope)
                or (
                    selector.artifact_id is not None
                    and int(group[5]) != selector.artifact_id
                )
            ):
                continue
        matched.append(incident)
    return matched


def _contains(identifiers, identifier):
    row = bisect_left(identifiers, identifier)
    return row < len(identifiers) and identifiers[row] == identifier


def incident_query(
    registry: IncidentRegistry,
    selector: IncidentFilter | None = None,
    *,
    view: IncidentView | str = IncidentView.EPISODES,
    limit: int = 1000,
    cursor: str | None = None,
    event_limit: int = 1000,
    max_key_bytes: int = 1048576,
    sources: tuple[IncidentObservations, ...] = (),
    support_limit: int = 1000,
) -> IncidentPage:
    """Inspect grouping and exact references; registry state alone is not an explanation.

    Episode pages include a bounded related observation prefix. The observations
    view independently pages every reference, including long-running episodes.
    Explicit sources attach selected captured analyses; missing sources remain
    unavailable. support_limit bounds related check links across the whole page.
    """
    if type(registry) is not IncidentRegistry:
        raise TypeError("Incident queries require an IncidentRegistry")
    if selector is not None and type(selector) is not IncidentFilter:
        raise TypeError("Incident selection requires IncidentFilter or None")
    if type(event_limit) is not int or not 1 <= event_limit <= 100000:
        raise ValueError("Incident event_limit must be from 1 through 100000")
    if type(max_key_bytes) is not int or not 1 <= max_key_bytes <= NULL_ID:
        raise ValueError("max_key_bytes must be a positive uint64 bound")
    if type(support_limit) is not int or not 1 <= support_limit <= 100000:
        raise ValueError("Incident support_limit must be from 1 through 100000")
    analysis_lookup, analysis_identities = bind_analysis(sources, registry.policy)
    selector = IncidentFilter() if selector is None else selector
    view = IncidentView(view)
    state = registry.export_arrays()
    episodes = {
        name.removeprefix("episodes_"): values
        for name, values in state.items()
        if name.startswith("episodes_")
    }
    observations = {
        name.removeprefix("events_"): values
        for name, values in state.items()
        if name.startswith("events_")
    }
    matched = _matching(registry, episodes, selector)
    event_indices = (
        array(
            "Q",
            (
                row
                for row, incident in enumerate(observations["incident_id"])
                if _contains(matched, incident)
            ),
        )
        if view is IncidentView.OBSERVATIONS
        else array("Q")
    )
    primary = matched if view is IncidentView.EPISODES else event_indices
    source_id = content_identity({"family": "incident-source-v1"}, state)
    query_id = query_identity(
        source_id,
        {
            "family": "incident",
            "view": str(view),
            "selector": asdict(selector),
            "limit": limit,
            "event_limit": event_limit,
            "max_key_bytes": max_key_bytes,
            "analysis_sources": analysis_identities,
            "support_limit": support_limit,
            "order": (
                "incident_id:ascending"
                if view is IncidentView.EPISODES
                else "observation_index:ascending"
            ),
        },
    )
    window = page_window(query_id, len(primary), limit=limit, cursor=cursor)
    selected = primary[window.start : window.stop]
    key_ids = array("Q")
    events = {name: array("Q") for name in ("observation_index", *observations)}
    if view is IncidentView.EPISODES:
        columns = {name: array("Q") for name in ("incident_id", *episodes)}
        for incident in selected:
            columns["incident_id"].append(incident)
            for name in episodes:
                columns[name].append(episodes[name][incident])
            key_ids.append(episodes["group_key_id"][incident])
        event_total = sum(
            episodes["occurrence_count"][incident] for incident in selected
        )
        for row, incident in enumerate(observations["incident_id"]):
            if not _contains(selected, incident):
                continue
            if len(events["observation_index"]) >= event_limit:
                break
            events["observation_index"].append(row)
            for name in observations:
                events[name].append(observations[name][row])
            key_ids.extend(
                (
                    observations["observation_key_id"][row],
                    observations["timing_key_id"][row],
                )
            )
    else:
        columns = {
            name: array("Q")
            for name in ("observation_index", *observations, "group_key_id")
        }
        for row in selected:
            columns["observation_index"].append(row)
            for name in observations:
                columns[name].append(observations[name][row])
            group = episodes["group_key_id"][observations["incident_id"][row]]
            columns["group_key_id"].append(group)
            key_ids.extend(
                (
                    group,
                    observations["observation_key_id"][row],
                    observations["timing_key_id"][row],
                )
            )
        event_total = 0
    keys = select_text(
        key_ids, registry.key_byte_length, registry.resolve_key, max_key_bytes
    )
    availability, reason = Availability.AVAILABLE, (
        QueryReason.NONE if len(primary) else QueryReason.NO_MATCH
    )
    if keys is None:
        availability, reason = Availability.UNAVAILABLE, QueryReason.KEY_BUDGET_EXCEEDED
        columns = {name: array("Q") for name in columns}
        events = {name: array("Q") for name in events}
        keys = empty_names()
    return IncidentPage(
        registry.registry_id,
        registry.policy,
        selector,
        view,
        availability,
        reason,
        freeze_columns(columns),
        freeze_columns(events),
        keys,
        registry.episode_count,
        registry.observation_count,
        len(primary),
        window.start,
        limit,
        event_limit,
        event_total,
        event_total > len(events["observation_index"]),
        max_key_bytes,
        select_analysis(
            freeze_columns(events if view is IncidentView.EPISODES else columns),
            keys,
            analysis_lookup,
            supplied=bool(sources),
            support_limit=support_limit,
            availability=availability,
            reason=reason,
        ),
        support_limit,
        window.next_cursor if availability is Availability.AVAILABLE else None,
        query_id,
    )
