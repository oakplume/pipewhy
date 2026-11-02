"""Content-bound read cursors and validated row windows; no authorization token."""

import base64
import binascii
from collections.abc import Buffer, Mapping
from hashlib import sha256
from enum import StrEnum
import json
from typing import NamedTuple

from pipewhy.model.arrays import IntegerView
from pipewhy.model.identities import require_sha256
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json

QUERY_SCHEMA_VERSION = "1.0"


class QueryReason(StrEnum):
    NONE = "NONE"
    NO_MATCH = "NO_MATCH"
    AMBIGUOUS_SELECTION = "AMBIGUOUS_SELECTION"
    SELECTION_UNAVAILABLE = "SELECTION_UNAVAILABLE"
    LABEL_BUDGET_EXCEEDED = "LABEL_BUDGET_EXCEEDED"
    LABEL_CATALOG_UNAVAILABLE = "LABEL_CATALOG_UNAVAILABLE"
    CONTEXT_INCOMPARABLE = "CONTEXT_INCOMPARABLE"
    KEY_BUDGET_EXCEEDED = "KEY_BUDGET_EXCEEDED"
    REFERENCE_EVIDENCE_NOT_SUPPLIED = "REFERENCE_EVIDENCE_NOT_SUPPLIED"
    DETAIL_NOT_RETAINED = "DETAIL_NOT_RETAINED"
    COMPARISON_DETAIL_NOT_SUPPLIED = "COMPARISON_DETAIL_NOT_SUPPLIED"


class PageWindow(NamedTuple):
    query_id: str
    start: int
    stop: int
    total_count: int
    limit: int
    next_cursor: str | None


def content_identity(descriptor, columns: Mapping[str, Buffer]) -> str:
    digest = sha256(b"pipewhy.query.source.v1\0")

    def frame(value):
        digest.update(len(value).to_bytes(8, "little"))
        digest.update(value)

    frame(canonical_json(descriptor))
    for name in sorted(columns):
        view = IntegerView(columns[name])
        frame(name.encode("utf-8"))
        frame(view.dtype.encode("ascii"))
        frame(view.buffer.cast("B"))
    return digest.hexdigest()


def query_identity(source_id: str, descriptor) -> str:
    require_sha256(source_id, "Query source identity")
    return sha256(
        b"pipewhy.query.v1\0"
        + bytes.fromhex(source_id)
        + canonical_json(
            {"schema_version": QUERY_SCHEMA_VERSION, "selection": descriptor}
        )
    ).hexdigest()


def _cursor(query_id, position):
    payload = canonical_json(
        {"version": "query-cursor-v1", "query_id": query_id, "position": str(position)}
    )
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def decode_cursor(cursor: str) -> tuple[str, int]:
    """Validate token structure without opening the captured query inputs."""
    if type(cursor) is not str or not cursor or len(cursor) > 1024:
        raise ValueError("Query cursor must be a bounded nonempty token")
    try:
        raw = base64.b64decode(
            cursor.encode("ascii") + b"=" * (-len(cursor) % 4),
            altchars=b"-_",
            validate=True,
        )
        value = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeError, binascii.Error) as error:
        raise ValueError("Malformed query cursor encoding") from error
    if (
        type(value) is not dict
        or set(value) != {"version", "query_id", "position"}
        or value["version"] != "query-cursor-v1"
    ):
        raise ValueError("Unsupported query cursor identity")
    query_id = value["query_id"]
    require_sha256(query_id, "Query cursor identity")
    position = value["position"]
    if (
        type(position) is not str
        or not 1 <= len(position) <= 20
        or not position.isascii()
        or not position.isdecimal()
    ):
        raise ValueError("Query cursor position requires a uint64 decimal string")
    number = int(position)
    if (
        number > NULL_ID
        or str(number) != position
        or _cursor(query_id, number) != cursor
    ):
        raise ValueError("Noncanonical query cursor")
    return query_id, number


def _position(cursor, query_id):
    identity, number = decode_cursor(cursor)
    if identity != query_id:
        raise ValueError("Unsupported or stale query cursor identity")
    return number


def page_window(
    query_id: str, total_count: int, *, limit: int = 1000, cursor: str | None = None
) -> PageWindow:
    require_sha256(query_id, "Query identity")
    if type(total_count) is not int or not 0 <= total_count <= NULL_ID:
        raise ValueError("Query row count must be uint64")
    if type(limit) is not int or not 1 <= limit <= 100000:
        raise ValueError("Query limit must be an integer from 1 through 100000")
    start = 0 if cursor is None else _position(cursor, query_id)
    if cursor is not None and not 0 < start < total_count:
        raise ValueError("Query cursor position is outside this result")
    stop = min(total_count, start + limit)
    return PageWindow(
        query_id,
        start,
        stop,
        total_count,
        limit,
        _cursor(query_id, stop) if stop < total_count else None,
    )
