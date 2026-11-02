"""Lossless JSON for bounded C7 pages and explicit C3/C5 receipts."""

from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from enum import Enum
import json

from pipewhy.fingerprint.records import ALGORITHM, ALGORITHM_ID, FingerprintContext
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.lineage.evidence import Evidence
from pipewhy.model.tables import NULL_ID
from pipewhy.query import (
    QUERY_SCHEMA_VERSION,
    DiffPage,
    ImpactPage,
    IncidentAnalysis,
    IncidentAnalysisSelection,
    IncidentPage,
    IntegrityPage,
    LineagePage,
    SelectedNames,
    SnapshotPage,
)
from pipewhy.snapshots.manifest import SnapshotMetadata

OUTPUT_SCHEMA_VERSION = "1.0"
type QueryPage = SnapshotPage | DiffPage | LineagePage | IncidentPage | ImpactPage | IntegrityPage
type JsonValue = None | bool | int | str | list[JsonValue] | dict[str, JsonValue]
PAGE_TYPES = (
    SnapshotPage,
    DiffPage,
    LineagePage,
    IncidentPage,
    ImpactPage,
    IntegrityPage,
)


def _encode(value: object) -> JsonValue:
    if isinstance(value, Enum):
        return _enum_value(value)
    if value is None or isinstance(value, (str, bool)):
        return value
    if type(value) is int:
        if not 0 <= value <= NULL_ID:
            raise ValueError("JSON control integers must be uint64")
        return str(value)
    if type(value) is SelectedNames:
        return {
            "name_ids": _encode(value.name_ids),
            "payload_utf8": bytes(value.payload).decode("utf-8"),
            "offsets": _encode(value.offsets),
            "lengths": _encode(value.lengths),
        }
    if type(value) is FingerprintState:
        return {
            "algorithm": ALGORITHM,
            "algorithm_id": ALGORITHM_ID,
            "context": _encode(value.context),
            "state_words": [str(word) for word in value.words],
        }
    if type(value) is SnapshotMetadata:
        return _encode(value.to_dict())
    if type(value) is FingerprintContext:
        return {
            "schema_id": value.schema_id,
            "profile_id": value.profile_id,
            "mode": str(value.mode),
            "context_id": value.identity,
        }
    if isinstance(value, memoryview):
        if value.ndim != 1 or not value.c_contiguous or value.format not in ("B", "Q"):
            raise TypeError("JSON arrays require contiguous uint8/uint64 views")
        return [int(item) if value.format == "B" else str(item) for item in value]
    if is_dataclass(value) and not isinstance(value, type):
        result = {
            field.name: _encode(getattr(value, field.name)) for field in fields(value)
        }
        if type(value) is Evidence:
            result["timing_known"] = value.timing_known
        return result
    if isinstance(value, Mapping):
        if any(type(key) is not str for key in value):
            raise TypeError("JSON metadata keys require strings")
        return {key: _encode(item) for key, item in value.items()}
    if isinstance(value, tuple):
        asdict = getattr(value, "_asdict", None)
        if callable(asdict):
            return _encode(_record(value, asdict()))
    if isinstance(value, (tuple, list)):
        return [_encode(item) for item in value]
    raise TypeError(f"Unsupported JSON result value: {type(value).__name__}")


def _enum_value(value: Enum) -> str | int:
    if type(value.value) not in (str, int):
        raise TypeError("JSON enum values require string/integer codes")
    return value.value


def _record(value, result):
    if type(value) in PAGE_TYPES:
        result.update(
            schema_version=value.schema_version,
            family=value.family,
            returned_count=value.returned_count,
            truncated=value.truncated,
        )
    if type(value) is IncidentPage:
        result.update(
            analysis_availability=value.analysis_availability,
            analysis_reason=value.analysis_reason,
        )
    if type(value) is ImpactPage:
        result["starts_truncated"] = value.starts_truncated
    if type(value) is IntegrityPage:
        result["impact_starts_truncated"] = value.impact_starts_truncated
    if type(value) in (IncidentAnalysis, IncidentAnalysisSelection):
        result["supports_truncated"] = value.supports_truncated
    return result


def _dump(document: JsonValue) -> str:
    return (
        json.dumps(
            document,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    )


def _document(family: str, result: object) -> str:
    return _dump(
        {
            "format": "pipewhy.result",
            "version": OUTPUT_SCHEMA_VERSION,
            "query_schema_version": QUERY_SCHEMA_VERSION,
            "family": family,
            "result": _encode(result),
        }
    )


def json_result(page: QueryPage) -> str:
    """Serialize only a selected query page; input capture owners are not accepted."""
    if type(page) not in PAGE_TYPES:
        raise TypeError("JSON result requires a supported C7 page")
    return _document(page.family, page)


def json_receipt(metadata: SnapshotMetadata) -> str:
    """Represent a validated snapshot receipt; publication is the caller's operation."""
    if type(metadata) is not SnapshotMetadata:
        raise TypeError("JSON receipt requires SnapshotMetadata")
    return _document("scan", metadata)


def json_fingerprint(state: FingerprintState) -> str:
    if type(state) is not FingerprintState:
        raise TypeError("JSON fingerprint requires FingerprintState")
    return _document("fingerprint", state)
