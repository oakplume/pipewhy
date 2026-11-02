"""Page-local directed graph text; complete source traversal remains in queries."""

from array import array
from bisect import bisect_left
from itertools import chain

from pipewhy.export.labels import display_label
from pipewhy.export.text import _code, _finish_text, _prepare_text
from pipewhy.lineage.graph import Relation
from pipewhy.lineage.index import _adjacency
from pipewhy.model.tables import NULL_ID
from pipewhy.query import LineagePage


def _cycle_closers(page: LineagePage) -> bytearray:
    adjacency = _adjacency(page.node_ids, page.columns["source_id"])
    targets = array(
        "Q",
        (
            bisect_left(page.node_ids, identifier)
            for identifier in page.columns["target_id"]
        ),
    )
    colors = bytearray(len(page.node_ids))
    closers = bytearray(page.returned_count)
    for start in range(len(page.node_ids)):
        if colors[start]:
            continue
        colors[start] = 1
        nodes = array("Q", [start])
        cursors = array("Q", [adjacency.offsets[start]])
        while nodes:
            vertex, cursor = nodes[-1], cursors[-1]
            if cursor == adjacency.offsets[vertex + 1]:
                colors[vertex] = 2
                nodes.pop()
                cursors.pop()
                continue
            cursors[-1] += 1
            edge = adjacency.edge_indices[cursor]
            target = targets[edge]
            if colors[target] == 1:
                closers[edge] = 1
            elif colors[target] == 0:
                colors[target] = 1
                nodes.append(target)
                cursors.append(adjacency.offsets[target])
    return closers


def _label(page, row, ascii_only):
    name_id = page.node_name_ids[row]
    if name_id == NULL_ID:
        return "[name unavailable]"
    value = page.names.resolve(name_id)
    label = display_label(value, ascii_only=ascii_only)
    return f'"{label}"' if value else label


def graph_text(
    page: LineagePage,
    *,
    width: int = 100,
    ascii_only: bool = False,
    max_bytes: int = 8388608,
) -> str:
    """Annotate cycles in selected edges without certifying omitted graph scope."""
    if type(page) is not LineagePage:
        raise TypeError("Directed graph text requires a selected LineagePage")
    output, document = _prepare_text(page, width, ascii_only, max_bytes)
    if any(len(values) != page.returned_count for values in page.columns.values()):
        raise ValueError("Selected graph edge columns must have equal lengths")
    if len(page.node_ids) != len(page.node_name_ids) or any(
        left >= right for left, right in zip(page.node_ids, page.node_ids[1:])
    ):
        raise ValueError(
            "Selected graph nodes require unique sorted IDs and parallel name IDs"
        )
    positions = {identifier: row for row, identifier in enumerate(page.node_ids)}
    if any(
        identifier not in positions
        for identifier in chain(page.columns["source_id"], page.columns["target_id"])
    ):
        raise ValueError("Selected graph endpoints require selected node IDs")
    closers = _cycle_closers(page)
    output.line(
        f"Graph coverage {page.graph.coverage}; names {page.name_availability}; evidence payloads {page.evidence_availability}"
    )
    output.line("Selected directed edge list; containment is separate")
    output.line(
        f"Selected cycle-closing edges: {sum(closers)}; markers concern this page only"
    )
    output.line("A page can omit other paths or connecting edges")
    for row, identifier in enumerate(page.node_ids):
        root = "; selected root" if identifier == page.selected_artifact_id else ""
        output.line(
            f"node {identifier}: {_label(page, row, ascii_only)} [name_id={page.node_name_ids[row]}{root}]"
        )
    seen: set[tuple[int, int]] = set()
    arrow = "->" if ascii_only else "→"
    for row, edge in enumerate(page.columns["edge_id"]):
        source, target = page.columns["source_id"][row], page.columns["target_id"][row]
        markers = []
        if closers[row]:
            markers.append("cycle closes in selected page")
        if source == target:
            markers.append("self-loop")
        if (source, target) in seen:
            markers.append("parallel selected edge")
        seen.add((source, target))
        evidence = page.columns["evidence_id"][row]
        missing = bisect_left(page.missing_evidence_ids, evidence)
        if (
            missing < len(page.missing_evidence_ids)
            and page.missing_evidence_ids[missing] == evidence
        ):
            markers.append("evidence unavailable")
        output.line(
            f"edge {edge}: {source} {_label(page, positions[source], ascii_only)} {arrow} {target} {_label(page, positions[target], ascii_only)} [{_code(Relation, page.columns['relation_id'][row])}; evidence={evidence}; transform={page.columns['transform_id'][row]}; {', '.join(markers)}]"
        )
    return _finish_text(output, document)
