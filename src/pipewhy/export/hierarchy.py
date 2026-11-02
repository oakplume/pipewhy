"""Render selected containment without fetching missing parents or source labels."""

from pipewhy.export.labels import display_label
from pipewhy.export.text import _finish_text, _prepare_text
from pipewhy.model.tables import NULL_ID
from pipewhy.query import SnapshotPage


def hierarchy_text(
    page: SnapshotPage,
    *,
    width: int = 100,
    ascii_only: bool = False,
    max_bytes: int = 8388608,
) -> str:
    """Show only selected parents/children, with explicit missing-page ancestry."""
    if type(page) is not SnapshotPage:
        raise TypeError("Containment text requires a selected SnapshotPage")
    output, document = _prepare_text(page, width, ascii_only, max_bytes)
    columns = page.columns
    identifiers = columns["artifact_id"]
    if any(len(values) != len(identifiers) for values in columns.values()):
        raise ValueError("Selected containment columns must have equal lengths")
    positions = {identifier: row for row, identifier in enumerate(identifiers)}
    if len(positions) != len(identifiers):
        raise ValueError("Selected containment IDs must be unique")
    children: list[list[int]] = [[] for _ in identifiers]
    roots: list[int] = []
    for row, parent in enumerate(columns["parent_id"]):
        if parent == NULL_ID or parent not in positions:
            roots.append(row)
        else:
            children[positions[parent]].append(row)
    order = identifiers.__getitem__
    roots.sort(key=order)
    for rows in children:
        rows.sort(key=order)
    stack: list[tuple[int, int, bool]] = [
        (row, 0, index == len(roots) - 1)
        for index, row in reversed(tuple(enumerate(roots)))
    ]
    output.line("Selected containment tree; parents outside this page are not expanded")
    output.line(
        "Indentation stops at depth 8; exact depth and parent IDs remain on every row"
    )
    visited = 0
    while stack:
        row, depth, last = stack.pop()
        visited += 1
        identifier = identifiers[row]
        parent = columns["parent_id"][row]
        name_id = columns["name_id"][row]
        label = display_label(page.names.resolve(name_id), ascii_only=ascii_only)
        marker = (
            ("`- " if last else "+- ") if ascii_only else ("└─ " if last else "├─ ")
        )
        qualifier = (
            "root"
            if parent == NULL_ID
            else "parent outside selected page" if parent not in positions else "child"
        )
        output.line(
            "  " * min(depth, 8)
            + marker
            + f"{identifier} {label} [{qualifier}; parent={parent}; kind={columns['kind_id'][row]}; name_id={name_id}; depth={depth}]"
        )
        stack.extend(
            (child, depth + 1, index == len(children[row]) - 1)
            for index, child in reversed(tuple(enumerate(children[row])))
        )
    if visited != len(identifiers):
        raise ValueError("Selected containment has an unrooted cycle")
    return _finish_text(output, document)
