"""Width-bounded selected tables with complete context and explicit output limits."""

from enum import IntEnum, IntFlag
from io import StringIO
import json
import unicodedata

from pipewhy.compare import Reason, Status
from pipewhy.compare.results import Flags
from pipewhy.export.json import QueryPage, json_receipt, json_result
from pipewhy.export.labels import display_label, safe_text
from pipewhy.lineage import (
    CheckStatus,
    EvidenceKind,
    ImpactFlags,
    IncidentFlags,
    RankingStatus,
    Relation,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.query import IntegrityMetric, MetricReason
from pipewhy.snapshots.manifest import SnapshotMetadata


def _width(char):
    return (
        0
        if unicodedata.combining(char)
        else 2 if unicodedata.east_asian_width(char) in ("W", "F") else 1
    )


def _wrap(value, width):
    line, occupied = "", 0
    for char in value:
        size = _width(char)
        if occupied + size > width:
            yield line
            line, occupied = "", 0
        line += char
        occupied += size
    yield line


def _pad(value, width):
    return value + " " * (width - sum(map(_width, value)))


class _TextOutput:
    def __init__(self, width, ascii_only, max_bytes):
        if type(width) is not int or not 40 <= width <= 240:
            raise ValueError("Text width must be from 40 through 240")
        if type(ascii_only) is not bool:
            raise ValueError("ascii_only must be boolean")
        if type(max_bytes) is not int or not 1 <= max_bytes <= NULL_ID:
            raise ValueError("Text max_bytes must be a positive uint64 bound")
        self.width, self.ascii_only, self.max_bytes = width, ascii_only, max_bytes
        self.bytes_written = 0
        self.stream = StringIO()

    def line(self, value=""):
        value = safe_text(value)
        if self.ascii_only:
            value = value.encode("ascii", errors="backslashreplace").decode("ascii")
        size = len(value.encode("utf-8")) + 1
        if size > self.max_bytes - self.bytes_written:
            raise ValueError(
                "Text output exceeds max_bytes; reduce query limits or increase the output budget"
            )
        wrapped = tuple(_wrap(value, self.width))
        size += len(wrapped) - 1
        if size > self.max_bytes - self.bytes_written:
            raise ValueError(
                "Wrapped text output exceeds max_bytes; reduce query limits or increase the output budget"
            )
        self.stream.write("\n".join(wrapped) + "\n")
        self.bytes_written += size


def _code(kind: type[IntEnum] | type[IntFlag], value):
    name = kind(value).name
    return f"{name} ({value})" if name is not None else str(value)


def _headers(page):
    extra = ("name",) if page.family in ("snapshot", "diff", "impact") else ()
    preferred = (
        "artifact_id",
        "name",
        "incident_id",
        "metric_id",
        "status",
        "reason",
        "flags",
    )
    names = (*page.columns, *extra)
    return [name for name in preferred if name in names] + sorted(
        name for name in names if name not in preferred
    )


def _cell(page, name, row, ascii_only):
    if name == "name":
        identifier = (
            page.columns["name_id"][row]
            if page.family == "snapshot"
            else page.artifact_name_ids[row]
        )
        return (
            "[unavailable]"
            if identifier == NULL_ID
            else display_label(page.names.resolve(identifier), ascii_only=ascii_only)
        )
    value = page.columns[name][row]
    if name == "status":
        return _code(Status, value)
    if name == "reason":
        return _code(MetricReason if page.family == "integrity" else Reason, value)
    if name == "relation_id":
        return _code(Relation, value)
    if name == "metric_id":
        return _code(IntegrityMetric, value)
    if name == "available":
        return "AVAILABLE" if value else "UNAVAILABLE"
    if name == "denominator" and value == NULL_ID:
        return "N/A"
    if name == "flags":
        kind = {"impact": ImpactFlags, "incident": IncidentFlags}.get(
            page.family, Flags
        )
        return _code(kind, value).replace("|", "\n")
    return str(value)


def _table(output, page):
    headers = _headers(page)
    panels = [headers[start : start + 3] for start in range(0, len(headers), 3)]
    for panel_index, panel in enumerate(panels):
        output.line(
            f"Selected table {panel_index + 1}/{len(panels)}; row numbers follow query order"
        )
        row_width = max(3, len(str(page.start + page.returned_count)))
        free = output.width - 3 * (len(panel) + 1) - 1 - row_width
        sizes = [row_width] + [free // len(panel)] * len(panel)
        border = "+" + "+".join("-" * (size + 2) for size in sizes) + "+"
        output.line(border)
        for row in range(-1, page.returned_count):
            cells = (
                ["row", *panel]
                if row == -1
                else [
                    str(page.start + row),
                    *(_cell(page, name, row, output.ascii_only) for name in panel),
                ]
            )
            wrapped = [
                tuple(
                    part
                    for logical_line in cell.split("\n")
                    for part in _wrap(safe_text(logical_line), size)
                )
                for cell, size in zip(cells, sizes, strict=True)
            ]
            for line in range(max(map(len, wrapped))):
                output.line(
                    "| "
                    + " | ".join(
                        _pad(parts[line] if line < len(parts) else "", size)
                        for parts, size in zip(wrapped, sizes, strict=True)
                    )
                    + " |"
                )
            output.line(border)


def _metadata_code(path):
    field = path.rsplit(".", 1)[-1]
    codes = {
        "scope_status": Status,
        "content_status": Status,
        "scope_reason": Reason,
        "content_reason": Reason,
        "ranking_status": RankingStatus,
    }
    if field == "status" and ".checks[" in "." + path:
        return CheckStatus
    if field == "kind" and "evidence" in path:
        return EvidenceKind
    return codes.get(field)


def _details(output, value, path):
    if isinstance(value, dict):
        for name, item in sorted(value.items()):
            _details(output, item, path + "." + name if path else name)
    elif isinstance(value, list) and any(
        isinstance(item, (dict, list)) for item in value
    ):
        for index, item in enumerate(value):
            _details(output, item, f"{path}[{index}]")
    else:
        kind = _metadata_code(path)
        output.line(
            path
            + " = "
            + (
                _code(kind, value)
                if kind is not None and type(value) is int
                else json.dumps(value, ensure_ascii=output.ascii_only)
            )
        )


def _prepare_text(page, width, ascii_only, max_bytes):
    output = _TextOutput(width, ascii_only, max_bytes)
    document = json.loads(json_result(page))["result"]
    output.line(f"PIPEWHY {page.family.upper()} | {page.availability} | {page.reason}")
    total = "unavailable" if page.total_count is None else str(page.total_count)
    output.line(
        f"Returned {page.returned_count}; matching total {total}; start {page.start}; more {page.truncated}"
    )
    return output, document


def _finish_text(output, document):
    output.line("Captured metadata and selected related evidence")
    document.pop("columns")
    _details(output, document, "")
    return output.stream.getvalue()


def text_result(
    page: QueryPage,
    *,
    width: int = 100,
    ascii_only: bool = False,
    max_bytes: int = 8388608,
) -> str:
    """Render selected facts and all non-primary qualifiers; never silently truncate.

    Row panels wrap identities rather than shortening them. A hard output budget
    fails before any text is returned, instead of returning an apparently full view.
    """
    output, document = _prepare_text(page, width, ascii_only, max_bytes)
    _table(output, page)
    return _finish_text(output, document)


def text_receipt(
    metadata: SnapshotMetadata,
    *,
    width: int = 100,
    ascii_only: bool = False,
    max_bytes: int = 8388608,
) -> str:
    output = _TextOutput(width, ascii_only, max_bytes)
    document = json.loads(json_receipt(metadata))["result"]
    output.line(f"PIPEWHY SCAN RECEIPT | coverage {metadata.coverage}")
    _details(output, document, "")
    return output.stream.getvalue()
