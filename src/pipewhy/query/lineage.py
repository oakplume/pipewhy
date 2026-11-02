"""Bound explicit lineage, selected names and supplied provenance independently."""

from array import array
from bisect import bisect_left
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from typing import NamedTuple

from pipewhy.compare.drill import Availability
from pipewhy.compare.results import freeze_columns
from pipewhy.lineage.evidence import Evidence
from pipewhy.lineage.graph import LineageContext, Relation
from pipewhy.lineage.index import LineageIndex
from pipewhy.lineage.reach import Direction, _relation_filter, _traverse
from pipewhy.model.tables import NULL_ID
from pipewhy.query.names import SelectedNames, empty_names, select_names
from pipewhy.query.catalogs import bind_graph_catalog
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


class LineagePage(NamedTuple):
    graph: LineageContext
    selector: ArtifactSelector
    selection_diagnostics: Selection | None
    selected_artifact_id: int
    direction: Direction
    depth: int | None
    relations: tuple[Relation, ...]
    availability: Availability
    reason: QueryReason
    columns: Mapping[str, memoryview]
    node_ids: memoryview
    node_name_ids: memoryview
    names: SelectedNames
    names_source: SnapshotMetadata | None
    names_discovery_complete: bool | None
    name_availability: Availability
    missing_name_count: int
    evidence: tuple[Evidence, ...]
    missing_evidence_ids: memoryview
    evidence_availability: Availability
    scope_node_count: int
    total_node_count: int | None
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
        return "lineage"

    @property
    def returned_count(self) -> int:
        return len(self.columns["edge_id"])

    @property
    def truncated(self) -> bool:
        return self.next_cursor is not None


def _bind_inputs(
    index: LineageIndex,
    catalog: ArtifactCatalog | None,
    evidence: tuple[Evidence, ...],
) -> tuple[Evidence, ...]:
    graph = index.graph
    bind_graph_catalog(graph.context, catalog)
    if type(evidence) is not tuple or any(
        type(item) is not Evidence for item in evidence
    ):
        raise TypeError("Lineage provenance requires a captured Evidence tuple")
    selected = tuple(sorted(evidence, key=lambda item: item.evidence_id))
    identifiers = array("Q", sorted(graph.evidence_ids))
    previous = None
    for item in selected:
        row = bisect_left(identifiers, item.evidence_id)
        if (
            item.evidence_id == previous
            or row == len(identifiers)
            or identifiers[row] != item.evidence_id
        ):
            raise ValueError(
                "Lineage evidence IDs must be unique within graph references"
            )
        if (
            item.source_version is not None
            and item.source_version != graph.context.source_version
        ):
            raise ValueError("Lineage evidence declaration version differs from graph")
        previous = item.evidence_id
    return selected


def _select(index, selector, catalog):
    diagnostics = None
    identifier = selector.artifact_id
    if identifier is None:
        if catalog is None:
            return (
                NULL_ID,
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.LABEL_CATALOG_UNAVAILABLE,
            )
        diagnostics = catalog.resolve(selector)
        if diagnostics.status is SelectionStatus.AMBIGUOUS:
            return (
                NULL_ID,
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.AMBIGUOUS_SELECTION,
            )
        if diagnostics.status is SelectionStatus.UNAVAILABLE:
            return (
                NULL_ID,
                diagnostics,
                Availability.UNAVAILABLE,
                QueryReason.SELECTION_UNAVAILABLE,
            )
        if diagnostics.status is SelectionStatus.NOT_FOUND_WITHIN_SCOPE:
            return NULL_ID, diagnostics, Availability.AVAILABLE, QueryReason.NO_MATCH
        identifier = diagnostics.artifact_id
    vertex = bisect_left(index.graph.sorted_ids, identifier)
    if (
        vertex == len(index.graph.sorted_ids)
        or index.graph.sorted_ids[vertex] != identifier
    ):
        return (
            NULL_ID,
            diagnostics,
            Availability.UNAVAILABLE,
            QueryReason.SELECTION_UNAVAILABLE,
        )
    return identifier, diagnostics, Availability.AVAILABLE, QueryReason.NONE


def lineage_query(
    index: LineageIndex,
    selector: ArtifactSelector,
    *,
    direction: Direction | str = Direction.FORWARD,
    depth: int | None = 1,
    relations: Iterable[Relation | int] = (
        Relation.COPY,
        Relation.TRANSFORM,
        Relation.DERIVED,
    ),
    catalog: ArtifactCatalog | None = None,
    evidence: tuple[Evidence, ...] = (),
    limit: int = 1000,
    cursor: str | None = None,
    max_label_bytes: int = 1048576,
) -> LineagePage:
    """Select explicit edges by minimum-hop depth; missing payloads stay unavailable.

    Supplied evidence availability describes captured payload presence, never proof
    of an operation or equality. Containment and time order are not inferred.
    """
    if type(index) is not LineageIndex or type(selector) is not ArtifactSelector:
        raise TypeError("Lineage queries require LineageIndex and ArtifactSelector")
    if depth is not None and (type(depth) is not int or not 0 <= depth <= NULL_ID):
        raise ValueError("Lineage depth must be uint64 or None for unbounded traversal")
    if type(max_label_bytes) is not int or not 1 <= max_label_bytes <= NULL_ID:
        raise ValueError("max_label_bytes must be a positive uint64 bound")
    direction = Direction(direction)
    mask, selected_relations = _relation_filter(relations)
    captured_evidence = _bind_inputs(index, catalog, evidence)
    identifier, diagnostics, availability, reason = _select(index, selector, catalog)
    graph = index.graph
    edges = bytearray(graph.edge_count)
    visited = bytearray(len(graph.sorted_ids))
    if identifier != NULL_ID:
        vertex = bisect_left(graph.sorted_ids, identifier)
        visited = _traverse(
            index, (vertex,), direction, mask, max_depth=depth, edge_mask=edges
        )
    total = sum(edges) if availability is Availability.AVAILABLE else None
    total_nodes = sum(visited) if availability is Availability.AVAILABLE else None
    source_id = content_identity(
        {
            "family": "lineage-source-v1",
            "graph": asdict(graph.context),
            "names_source": catalog.identity if catalog is not None else None,
            "evidence": [asdict(item) for item in captured_evidence],
        },
        {
            **graph.columns,
            "inventory_artifact_ids": graph.artifact_ids,
            "inventory_evidence_ids": graph.evidence_ids,
            "inventory_transform_ids": graph.transform_ids,
        },
    )
    query_id = query_identity(
        source_id,
        {
            "family": "lineage",
            "selector": asdict(selector),
            "direction": str(direction),
            "depth": depth,
            "relations": [int(relation) for relation in selected_relations],
            "limit": limit,
            "max_label_bytes": max_label_bytes,
            "order": "edge_id:ascending",
        },
    )
    window = page_window(
        query_id, total if total is not None else 0, limit=limit, cursor=cursor
    )
    columns = {
        name: array("B" if values.format == "B" else "Q")
        for name, values in graph.columns.items()
    }
    position = 0
    if availability is Availability.AVAILABLE:
        for row in index.edge_order:
            if not edges[row]:
                continue
            if window.start <= position < window.stop:
                for name in columns:
                    columns[name].append(graph.columns[name][row])
            position += 1
    nodes = array(
        "Q",
        sorted(
            set(columns["source_id"])
            | set(columns["target_id"])
            | ({identifier} if identifier != NULL_ID else set())
        ),
    )
    node_names = array("Q")
    for node in nodes:
        row = catalog._position(node) if catalog is not None else NULL_ID
        node_names.append(
            catalog.columns["name_id"][row]
            if catalog is not None and row != NULL_ID
            else NULL_ID
        )
    names = (
        select_names(
            catalog, (name for name in node_names if name != NULL_ID), max_label_bytes
        )
        if catalog is not None
        else empty_names()
    )
    missing_names = sum(name == NULL_ID for name in node_names)
    name_availability = (
        Availability.AVAILABLE
        if catalog is not None and missing_names == 0
        else Availability.UNAVAILABLE
    )
    if names is None:
        availability, reason, name_availability = (
            Availability.UNAVAILABLE,
            QueryReason.LABEL_BUDGET_EXCEEDED,
            Availability.UNAVAILABLE,
        )
        columns = {name: array(values.typecode) for name, values in columns.items()}
        nodes, node_names, names, missing_names = (
            array("Q"),
            array("Q"),
            empty_names(),
            0,
        )
    references = sorted(set(columns["evidence_id"]))
    evidence_ids = array("Q", (item.evidence_id for item in captured_evidence))
    payloads = []
    missing_evidence = array("Q")
    for reference in references:
        row = bisect_left(evidence_ids, reference)
        if row < len(evidence_ids) and evidence_ids[row] == reference:
            payloads.append(captured_evidence[row])
        else:
            missing_evidence.append(reference)
    return LineagePage(
        graph.context,
        selector,
        diagnostics,
        identifier,
        direction,
        depth,
        selected_relations,
        availability,
        reason,
        freeze_columns(columns),
        memoryview(nodes.tobytes()).cast("Q"),
        memoryview(node_names.tobytes()).cast("Q"),
        names,
        catalog.metadata if catalog is not None else None,
        catalog.discovery_complete if catalog is not None else None,
        name_availability,
        missing_names,
        tuple(payloads),
        memoryview(missing_evidence.tobytes()).cast("Q"),
        Availability.UNAVAILABLE if missing_evidence else Availability.AVAILABLE,
        len(graph.sorted_ids),
        total_nodes,
        total,
        window.start,
        limit,
        max_label_bytes,
        window.next_cursor if availability is Availability.AVAILABLE else None,
        query_id,
    )
