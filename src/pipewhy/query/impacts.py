"""Page unique potential exposure without upgrading it to observed corruption."""

from array import array
from collections.abc import Mapping
from dataclasses import asdict
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, Reason
from pipewhy.compare.drill import Availability
from pipewhy.compare.results import Status, freeze_columns
from pipewhy.lineage.graph import LineageContext, Relation
from pipewhy.lineage.impact import ImpactFlags, ImpactResult
from pipewhy.model.tables import NULL_ID
from pipewhy.query.catalogs import (
    artifact_names,
    bind_comparison_catalog,
    bind_graph_catalog,
)
from pipewhy.query.names import SelectedNames, empty_names
from pipewhy.query.paging import (
    QUERY_SCHEMA_VERSION,
    QueryReason,
    content_identity,
    page_window,
    query_identity,
)
from pipewhy.query.selectors import ArtifactCatalog
from pipewhy.snapshots.manifest import SnapshotMetadata


class ImpactPage(NamedTuple):
    graph: LineageContext
    before: ComparisonContext | None
    after: ComparisonContext | None
    scope_status: Status | None
    scope_reason: Reason | None
    resolution: str | None
    start_ids: memoryview
    scope_start_count: int
    start_limit: int
    relations: tuple[Relation, ...]
    include_starts: bool
    observed_availability: Availability
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    artifact_name_ids: memoryview
    names: SelectedNames
    names_source: SnapshotMetadata | None
    names_discovery_complete: bool | None
    name_availability: Availability
    missing_name_count: int
    scope_potential_count: int
    scope_observed_changed_count: int
    scope_without_observation_count: int
    total_count: int
    start: int
    limit: int
    max_label_bytes: int
    next_cursor: str | None
    query_id: str

    @property
    def schema_version(self) -> str:
        return QUERY_SCHEMA_VERSION

    @property
    def family(self) -> str:
        return "impact"

    @property
    def returned_count(self) -> int:
        return len(self.columns["artifact_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None

    @property
    def starts_truncated(self) -> bool:
        return len(self.start_ids) < self.scope_start_count


def impact_query(
    result: ImpactResult,
    *,
    catalog: ArtifactCatalog | None = None,
    limit: int = 1000,
    cursor: str | None = None,
    max_label_bytes: int = 1048576,
    start_limit: int = 1000,
) -> ImpactPage:
    """Select trusted L1 impact output, already scoped by explicit starts/relations.

    Observation availability means the comparison input was supplied. Its unknown
    and incomparable statuses still apply, independently of graph reachability.
    """
    if type(result) is not ImpactResult:
        raise TypeError("Impact queries require an ImpactResult")
    if type(max_label_bytes) is not int or not 1 <= max_label_bytes <= NULL_ID:
        raise ValueError("max_label_bytes must be a positive uint64 bound")
    if type(start_limit) is not int or not 1 <= start_limit <= 100000:
        raise ValueError("Impact start_limit must be from 1 through 100000")
    bind_graph_catalog(result.graph, catalog)
    comparison = result.divergence.comparison if result.divergence is not None else None
    if comparison is not None:
        bind_comparison_catalog(comparison, catalog)
    before = comparison.before if comparison is not None else None
    after = comparison.after if comparison is not None else None
    scope_status = comparison.overall if comparison is not None else None
    scope_reason = comparison.reason if comparison is not None else None
    resolution = comparison.resolution if comparison is not None else None
    source_id = content_identity(
        {
            "family": "impact-source-v1",
            "graph": asdict(result.graph),
            "before": asdict(before) if before is not None else None,
            "after": asdict(after) if after is not None else None,
            "scope_status": int(scope_status) if scope_status is not None else None,
            "scope_reason": int(scope_reason) if scope_reason is not None else None,
            "resolution": resolution,
            "relations": list(result.relations),
            "include_starts": result.include_starts,
            "catalog": catalog.identity if catalog is not None else None,
        },
        {**result.columns, "start_ids": result.start_ids},
    )
    query_id = query_identity(
        source_id,
        {
            "family": "impact",
            "order": "artifact_id:ascending",
            "limit": limit,
            "max_label_bytes": max_label_bytes,
            "start_limit": start_limit,
        },
    )
    window = page_window(query_id, result.potential_count, limit=limit, cursor=cursor)
    columns = {
        name: array(
            "B" if values.itemsize == 1 else "Q", values[window.start : window.stop]
        )
        for name, values in result.columns.items()
    }
    naming = artifact_names(catalog, columns["artifact_id"], max_label_bytes)
    names, name_ids = naming.names, naming.identifiers
    missing, name_availability = naming.missing_count, naming.availability
    availability, reason = Availability.AVAILABLE, (
        QueryReason.NONE if result.potential_count else QueryReason.NO_MATCH
    )
    if names is None:
        availability, reason = (
            Availability.UNAVAILABLE,
            QueryReason.LABEL_BUDGET_EXCEEDED,
        )
        columns = {name: array(values.typecode) for name, values in columns.items()}
        names, name_ids, missing = empty_names(), memoryview(b"").cast("Q"), 0
    return ImpactPage(
        result.graph,
        before,
        after,
        scope_status,
        scope_reason,
        resolution,
        memoryview(result.start_ids[:start_limit].tobytes()).cast("Q"),
        len(result.start_ids),
        start_limit,
        result.relations,
        result.include_starts,
        Availability.AVAILABLE if comparison is not None else Availability.UNAVAILABLE,
        availability,
        reason,
        freeze_columns(columns),
        name_ids,
        names,
        catalog.metadata if catalog is not None else None,
        catalog.discovery_complete if catalog is not None else None,
        name_availability,
        missing,
        result.potential_count,
        result.observed_changed_count,
        sum(
            bool(flags & ImpactFlags.WITHOUT_OBSERVATION_ROW)
            for flags in result.columns["flags"]
        ),
        result.potential_count,
        window.start,
        limit,
        max_label_bytes,
        window.next_cursor if availability is Availability.AVAILABLE else None,
        query_id,
    )
