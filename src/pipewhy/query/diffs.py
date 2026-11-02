"""Page C6 facts without rewriting scope certainty or guessing missing names."""

from array import array
from bisect import bisect_left
from collections.abc import Mapping
from dataclasses import asdict
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, RESOLUTIONS, Reason
from pipewhy.compare.drill import Availability
from pipewhy.compare.results import ComparisonResult, Status, freeze_columns
from pipewhy.model.tables import NULL_ID
from pipewhy.query.names import SelectedNames, empty_names
from pipewhy.query.catalogs import artifact_names, bind_comparison_catalog
from pipewhy.query.paging import (
    QUERY_SCHEMA_VERSION,
    QueryReason,
    content_identity,
    page_window,
    query_identity,
)
from pipewhy.query.selectors import (
    ArtifactCatalog,
    ArtifactSelector,
    Selection,
    SelectionStatus,
)
from pipewhy.snapshots.manifest import SnapshotMetadata


class DiffPage(NamedTuple):
    before: ComparisonContext
    after: ComparisonContext
    scope_status: Status
    scope_reason: Reason
    resolution: str
    requested_resolution: str
    selector: ArtifactSelector | None
    selection_diagnostics: Selection | None
    names_source: SnapshotMetadata | None
    names_discovery_complete: bool | None
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    artifact_name_ids: memoryview
    names: SelectedNames
    name_availability: Availability
    missing_name_count: int
    scope_row_count: int
    total_count: int | None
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
        return "diff"

    @property
    def returned_count(self) -> int:
        return len(self.columns["artifact_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None


def _position(identifiers, identifier):
    row = bisect_left(identifiers, identifier)
    return row if row < len(identifiers) and identifiers[row] == identifier else NULL_ID


def _selection(result, selector, catalog):
    identifiers = result.columns["artifact_id"]
    diagnostics = None
    if selector is None:
        return (
            range(len(identifiers)),
            diagnostics,
            Availability.AVAILABLE,
            QueryReason.NONE,
        )
    identifier = selector.artifact_id
    if identifier is None:
        if catalog is None:
            return (
                (),
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.LABEL_CATALOG_UNAVAILABLE,
            )
        diagnostics = catalog.resolve(selector)
        if diagnostics.status is SelectionStatus.AMBIGUOUS:
            return (
                (),
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.AMBIGUOUS_SELECTION,
            )
        if diagnostics.status is SelectionStatus.UNAVAILABLE:
            return (
                (),
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.SELECTION_UNAVAILABLE,
            )
        if diagnostics.status is SelectionStatus.NOT_FOUND_WITHIN_SCOPE:
            return (), diagnostics, Availability.AVAILABLE, QueryReason.NO_MATCH
        identifier = diagnostics.artifact_id
    row = _position(identifiers, identifier)
    if row != NULL_ID:
        return (row,), diagnostics, Availability.AVAILABLE, QueryReason.NONE
    if result.overall is Status.INCOMPARABLE:
        return (
            (),
            diagnostics,
            Availability.UNAVAILABLE,
            QueryReason.CONTEXT_INCOMPARABLE,
        )
    if (
        not result.before.discovery_complete
        or not result.after.discovery_complete
        or any(
            RESOLUTIONS[context.resolution] > RESOLUTIONS[result.resolution]
            for context in (result.before, result.after)
        )
        or (catalog is not None and catalog._position(identifier) != NULL_ID)
    ):
        return (
            (),
            diagnostics,
            Availability.UNAVAILABLE,
            QueryReason.SELECTION_UNAVAILABLE,
        )
    return (), diagnostics, Availability.AVAILABLE, QueryReason.NO_MATCH


def diff_query(
    result: ComparisonResult,
    selector: ArtifactSelector | None = None,
    *,
    catalog: ArtifactCatalog | None = None,
    limit: int = 1000,
    cursor: str | None = None,
    max_label_bytes: int = 1048576,
    resolution: str | None = None,
) -> DiffPage:
    """Inspect trusted C6 producer output; optional names bind an explicit endpoint.

    Stable IDs select comparison rows, including removed artifacts, independently
    of the chosen name catalog. Names/paths select only within that captured catalog.
    Missing names do not erase captured comparison facts or become current reads.
    """
    if type(result) is not ComparisonResult:
        raise TypeError("Diff queries require a ComparisonResult")
    if selector is not None and type(selector) is not ArtifactSelector:
        raise TypeError("Diff selection requires ArtifactSelector or None")
    if type(max_label_bytes) is not int or not 1 <= max_label_bytes <= NULL_ID:
        raise ValueError("max_label_bytes must be a positive uint64 bound")
    requested = result.resolution if resolution is None else resolution
    if type(requested) is not str or requested not in RESOLUTIONS:
        raise ValueError("Unsupported requested query resolution")
    if RESOLUTIONS[requested] < RESOLUTIONS[result.resolution]:
        raise ValueError(
            "Coarser resolution requires an explicitly materialized comparison"
        )
    bind_comparison_catalog(result, catalog)
    rows, diagnostics, availability, reason = _selection(result, selector, catalog)
    if any(
        RESOLUTIONS[context.resolution] < RESOLUTIONS[requested]
        for context in (result.before, result.after)
    ):
        rows, availability, reason = (
            (),
            Availability.UNAVAILABLE,
            QueryReason.DETAIL_NOT_RETAINED,
        )
    elif RESOLUTIONS[result.resolution] < RESOLUTIONS[requested]:
        rows, availability, reason = (
            (),
            Availability.UNAVAILABLE,
            QueryReason.COMPARISON_DETAIL_NOT_SUPPLIED,
        )
    total = len(rows) if availability is Availability.AVAILABLE else None
    source_id = content_identity(
        {
            "family": "diff-source-v1",
            "comparison_schema_version": result.schema_version,
            "before": asdict(result.before),
            "after": asdict(result.after),
            "scope_status": int(result.overall),
            "scope_reason": int(result.reason),
            "resolution": result.resolution,
            "names_source": catalog.identity if catalog is not None else None,
        },
        result.columns,
    )
    query_id = query_identity(
        source_id,
        {
            "family": "diff",
            "selector": asdict(selector) if selector is not None else None,
            "limit": limit,
            "max_label_bytes": max_label_bytes,
            "requested_resolution": requested,
            "order": "artifact_id:ascending",
        },
    )
    window = page_window(
        query_id, total if total is not None else 0, limit=limit, cursor=cursor
    )
    columns = {
        name: array("B" if values.format == "B" else "Q")
        for name, values in result.columns.items()
    }
    if availability is Availability.AVAILABLE:
        for row in rows[window.start : window.stop]:
            for name in columns:
                columns[name].append(result.columns[name][row])
        if result.overall is Status.INCOMPARABLE:
            reason = QueryReason.CONTEXT_INCOMPARABLE
        elif total == 0:
            reason = QueryReason.NO_MATCH
    naming = artifact_names(catalog, columns["artifact_id"], max_label_bytes)
    name_ids, names = naming.identifiers, naming.names
    missing_names, name_availability = naming.missing_count, naming.availability
    if names is None:
        availability, reason, name_availability = (
            Availability.UNAVAILABLE,
            QueryReason.LABEL_BUDGET_EXCEEDED,
            Availability.UNAVAILABLE,
        )
        columns = {name: array(values.typecode) for name, values in columns.items()}
        name_ids, names, missing_names = memoryview(b"").cast("Q"), empty_names(), 0
    return DiffPage(
        result.before,
        result.after,
        result.overall,
        result.reason,
        result.resolution,
        requested,
        selector,
        diagnostics,
        catalog.metadata if catalog is not None else None,
        catalog.discovery_complete if catalog is not None else None,
        availability,
        reason,
        freeze_columns(columns),
        name_ids,
        names,
        name_availability,
        missing_names,
        len(result.columns["artifact_id"]),
        total,
        window.start,
        limit,
        max_label_bytes,
        window.next_cursor if availability is Availability.AVAILABLE else None,
        query_id,
    )
