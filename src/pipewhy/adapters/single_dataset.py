"""Discovery and unknown-lineage evidence for configured single datasets."""

from array import array
from dataclasses import dataclass
from itertools import batched
import re

from pipewhy.adapters.contracts import Discovery, LineageResult, UNKNOWN_LINEAGE_FAILURE
from pipewhy.model.identities import require_id, require_sha256
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, TABLE_SCHEMAS
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class SourceCapabilities:
    schema_version: str
    consistency: str
    historical_reads: bool
    scalar_types: tuple[str, ...]
    discovery: str
    lineage: str


def valid_source_id(value: object) -> bool:
    return (
        type(value) is str
        and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value) is not None
    )


def read_batch_limit(
    format_name: str,
    artifact_id: int,
    source_version: str,
    batch_size: int,
    configured: int,
) -> int:
    label = format_name
    require_id(artifact_id, label + " artifact")
    if artifact_id != 1:
        raise ValueError(label + " read requires the configured records artifact")
    require_sha256(source_version, label + " source version")
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError(label + " read batch size must be a positive integer")
    return min(batch_size, configured)


def _scope(scope: int, label: str) -> tuple[int, ...]:
    require_id(scope, label + " scope")
    if scope not in (0, 1):
        raise ValueError("Unknown " + label + " discovery scope")
    return (0, 1) if scope == 0 else (1,)


def discover(
    namespace: str, source_id: str, format_name: str, scope: int, batch_size: int
) -> Discovery:
    selected = _scope(scope, format_name.upper())
    if type(batch_size) is not int or batch_size < 1:
        raise ValueError(
            format_name.upper() + " discovery batch size must be a positive integer"
        )
    labels = LabelDictionary()
    labels.intern(format_name + ":" + source_id)
    labels.intern("records")
    batches = tuple(
        {
            "artifact_id": array("Q", group),
            "parent_id": array("Q", (NULL_ID if item == 0 else 0 for item in group)),
            "kind_id": array("B", (int(item == 1) for item in group)),
            "name_id": array("Q", group),
        }
        for group in batched(selected, min(batch_size, len(selected)))
    )
    return Discovery(namespace, scope, batches, labels.export_arrays(), "COMPLETE")


def unknown_lineage(namespace: str, format_name: str, scope: int) -> LineageResult:
    _scope(scope, format_name.upper())
    edges = {
        name: array("B" if name == "relation_id" else "Q")
        for name in TABLE_SCHEMAS["edges"].columns
    }
    return LineageResult(
        namespace,
        edges,
        canonical_json([]),
        canonical_json([]),
        "UNKNOWN",
        (UNKNOWN_LINEAGE_FAILURE,),
    )
