"""Bounded artifact inventory pages with captured labels and full scope metadata."""

from array import array
from collections.abc import Mapping
from dataclasses import asdict
from typing import NamedTuple

from pipewhy.compare.drill import Availability
from pipewhy.compare.results import freeze_columns
from pipewhy.model.tables import NULL_ID
from pipewhy.query.paging import (
    QUERY_SCHEMA_VERSION,
    QueryReason,
    page_window,
    query_identity,
)
from pipewhy.query.names import SelectedNames, empty_names, select_names
from pipewhy.query.selectors import (
    ArtifactCatalog,
    ArtifactSelector,
    Selection,
    SelectionStatus,
)
from pipewhy.snapshots.manifest import SnapshotMetadata


class SnapshotPage(NamedTuple):
    metadata: SnapshotMetadata
    discovery_complete: bool
    selection: Selection | None
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    names: SelectedNames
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
        return "snapshot"

    @property
    def returned_count(self) -> int:
        return len(self.columns["artifact_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None


def snapshot_query(
    catalog: ArtifactCatalog,
    selector: ArtifactSelector | None = None,
    *,
    limit: int = 1000,
    cursor: str | None = None,
    max_label_bytes: int = 1048576,
) -> SnapshotPage:
    """Page the captured artifact inventory; retained resolution stays in metadata.

    This view does not fetch or invent record/value payloads. Original captured name
    IDs remain unchanged; only names referenced by returned rows are expanded.
    """
    if type(catalog) is not ArtifactCatalog:
        raise TypeError("Snapshot queries require an ArtifactCatalog")
    if type(max_label_bytes) is not int or not 1 <= max_label_bytes <= NULL_ID:
        raise ValueError("max_label_bytes must be a positive uint64 bound")
    selection = catalog.resolve(selector) if selector is not None else None
    total = len(catalog.sorted_ids) if selection is None else selection.candidate_count
    query_id = query_identity(
        catalog.identity,
        {
            "family": "snapshot",
            "view": "artifact-inventory",
            "selector": asdict(selector) if selector is not None else None,
            "limit": limit,
            "max_label_bytes": max_label_bytes,
            "order": "artifact_id:ascending",
        },
    )
    window = page_window(query_id, total, limit=limit, cursor=cursor)
    columns = {
        name: array("B" if name == "kind_id" else "Q") for name in catalog.columns
    }
    availability, reason = Availability.AVAILABLE, QueryReason.NONE
    if selection is not None and selection.status in (
        SelectionStatus.AMBIGUOUS,
        SelectionStatus.UNAVAILABLE,
    ):
        if cursor is not None:
            raise ValueError("Unavailable selection cannot continue a query cursor")
        availability = Availability.UNAVAILABLE
        reason = (
            QueryReason.AMBIGUOUS_SELECTION
            if selection.status is SelectionStatus.AMBIGUOUS
            else QueryReason.SELECTION_UNAVAILABLE
        )
    else:
        identifiers = (
            catalog.sorted_ids if selection is None else selection.candidate_ids
        )
        for identifier in identifiers[window.start : window.stop]:
            row = catalog._position(identifier)
            for name in columns:
                columns[name].append(catalog.columns[name][row])
        if total == 0:
            reason = QueryReason.NO_MATCH
    names = select_names(catalog, columns["name_id"], max_label_bytes)
    if names is None:
        availability, reason = (
            Availability.UNAVAILABLE,
            QueryReason.LABEL_BUDGET_EXCEEDED,
        )
        columns = {name: array(values.typecode) for name, values in columns.items()}
        names = empty_names()
    assert names is not None
    return SnapshotPage(
        catalog.metadata,
        catalog.discovery_complete,
        selection,
        availability,
        reason,
        freeze_columns(columns),
        names,
        total,
        window.start,
        limit,
        max_label_bytes,
        window.next_cursor if availability is Availability.AVAILABLE else None,
        query_id,
    )
