"""Strict C5 capture metadata and canonical manifest encoding."""

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

from pipewhy.fingerprint.records import ALGORITHM, ALGORITHM_ID, FingerprintContext
from pipewhy.model.tables import NULL_ID, SCHEMA_VERSION
from pipewhy.snapshots.arrays import ArrayDescriptor, uint64_text, write_bytes


def snapshot_id(value: object) -> str:
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        raise ValueError("Snapshot ID must be 32 lowercase hexadecimal characters")
    return value


def _uint64(value, label):
    if type(value) is not int or not 0 <= value <= NULL_ID:
        raise ValueError(f"{label} must be uint64")


def _text(value):
    if type(value) is not str or not value:
        raise ValueError("Capture text and failure reasons must be nonempty strings")
    value.encode("utf-8")


def _fields(value, expected, label):
    if type(value) is not dict or set(value) != expected:
        raise ValueError(f"Unsupported {label} field set")


@dataclass(frozen=True)
class SnapshotMetadata:
    snapshot_id: str
    source_namespace: str
    source_version: str
    source_consistency: str
    scope: str
    started_at_ns: int
    finished_at_ns: int
    context: FingerprintContext
    resolution: str
    coverage: str
    expected_records: int | None
    returned_records: int
    failures: tuple[str, ...] = ()
    parent_id: str | None = None

    def __post_init__(self):
        snapshot_id(self.snapshot_id)
        if self.parent_id is not None:
            snapshot_id(self.parent_id)
            if self.parent_id == self.snapshot_id:
                raise ValueError("Snapshot cannot be its own parent")
        for value in (
            self.source_namespace,
            self.source_version,
            self.source_consistency,
            self.scope,
        ):
            _text(value)
        for value, label in (
            (self.started_at_ns, "Start time"),
            (self.finished_at_ns, "Finish time"),
            (self.returned_records, "Returned records"),
        ):
            _uint64(value, label)
        if self.finished_at_ns < self.started_at_ns:
            raise ValueError("Capture finish precedes start")
        if type(self.context) is not FingerprintContext:
            raise ValueError("Snapshot requires a current fingerprint context")
        if self.resolution not in ("dataset", "record", "value"):
            raise ValueError("Unsupported snapshot resolution")
        if self.coverage not in ("COMPLETE", "PARTIAL", "UNAVAILABLE"):
            raise ValueError("Unsupported snapshot coverage")
        if type(self.failures) is not tuple:
            raise ValueError("Capture failures must be an immutable tuple")
        for reason in self.failures:
            _text(reason)
        if self.expected_records is not None:
            _uint64(self.expected_records, "Expected records")
            if self.returned_records > self.expected_records:
                raise ValueError("Returned records exceed expected records")
        if self.coverage == "COMPLETE":
            if (
                self.expected_records is None
                or self.returned_records != self.expected_records
                or self.failures
            ):
                raise ValueError(
                    "Complete coverage requires matching known counts and no failures"
                )
        elif not self.failures or (
            self.coverage == "UNAVAILABLE" and self.returned_records != 0
        ):
            raise ValueError(
                "Incomplete coverage requires explicit failures and consistent counts"
            )

    def to_dict(self):
        context = self.context
        return {
            "snapshot_id": self.snapshot_id,
            "parent_id": self.parent_id,
            "source_namespace": self.source_namespace,
            "source_version": self.source_version,
            "source_consistency": self.source_consistency,
            "scope": self.scope,
            "started_at_ns": str(self.started_at_ns),
            "finished_at_ns": str(self.finished_at_ns),
            "resolution": self.resolution,
            "coverage": {
                "status": self.coverage,
                "expected_records": (
                    None
                    if self.expected_records is None
                    else str(self.expected_records)
                ),
                "returned_records": str(self.returned_records),
                "failures": list(self.failures),
            },
            "fingerprint": {
                "algorithm": ALGORITHM,
                "algorithm_id": ALGORITHM_ID,
                "context_id": context.identity,
                "profile_id": context.profile_id,
                "schema_id": context.schema_id,
                "mode": str(context.mode),
            },
        }

    @classmethod
    def from_dict(cls, metadata) -> SnapshotMetadata:
        _fields(
            metadata,
            {
                "snapshot_id",
                "parent_id",
                "source_namespace",
                "source_version",
                "source_consistency",
                "scope",
                "started_at_ns",
                "finished_at_ns",
                "resolution",
                "coverage",
                "fingerprint",
            },
            "snapshot metadata",
        )
        capture, fingerprint = metadata["coverage"], metadata["fingerprint"]
        _fields(
            capture,
            {"status", "expected_records", "returned_records", "failures"},
            "coverage",
        )
        _fields(
            fingerprint,
            {
                "algorithm",
                "algorithm_id",
                "context_id",
                "profile_id",
                "schema_id",
                "mode",
            },
            "fingerprint",
        )
        context = FingerprintContext(
            fingerprint["schema_id"], fingerprint["profile_id"], fingerprint["mode"]
        )
        if (
            fingerprint["algorithm"] != ALGORITHM
            or fingerprint["algorithm_id"] != ALGORITHM_ID
            or fingerprint["context_id"] != context.identity
        ):
            raise ValueError(
                "Unsupported fingerprint algorithm or mismatched context identity"
            )
        if type(capture["failures"]) is not list:
            raise ValueError("Stored capture failures must be a list")
        return cls(
            metadata["snapshot_id"],
            metadata["source_namespace"],
            metadata["source_version"],
            metadata["source_consistency"],
            metadata["scope"],
            uint64_text(metadata["started_at_ns"]),
            uint64_text(metadata["finished_at_ns"]),
            context,
            metadata["resolution"],
            capture["status"],
            (
                None
                if capture["expected_records"] is None
                else uint64_text(capture["expected_records"])
            ),
            uint64_text(capture["returned_records"]),
            tuple(capture["failures"]),
            metadata["parent_id"],
        )


def manifest_bytes(
    metadata: SnapshotMetadata, arrays: Mapping[str, ArrayDescriptor]
) -> bytes:
    if any(name != descriptor.name for name, descriptor in arrays.items()):
        raise ValueError("Array names disagree with their descriptors")
    if metadata.returned_records > 0 and not any(
        descriptor.count for descriptor in arrays.values()
    ):
        raise ValueError("Returned records require retained array payloads")
    document = {
        "format": "pipewhy.snapshot",
        "version": 1,
        "array_schema_version": SCHEMA_VERSION,
        "snapshot": metadata.to_dict(),
        "arrays": {
            name: descriptor.to_dict() for name, descriptor in sorted(arrays.items())
        },
    }
    return canonical_json(document)


def canonical_json(document) -> bytes:
    return json.dumps(
        document,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate manifest key: {key}")
        result[key] = value
    return result


def decode_json(payload: bytes):
    return json.loads(payload, object_pairs_hook=_unique_object)


def parse_manifest(
    payload: bytes,
) -> tuple[SnapshotMetadata, dict[str, ArrayDescriptor]]:
    document = decode_json(payload)
    _fields(
        document,
        {"format", "version", "array_schema_version", "snapshot", "arrays"},
        "manifest",
    )
    if (
        document["format"] != "pipewhy.snapshot"
        or type(document["version"]) is not int
        or document["version"] != 1
    ):
        raise ValueError("Unsupported snapshot format or version")
    if document["array_schema_version"] != SCHEMA_VERSION:
        raise ValueError("Unsupported snapshot array schema version")
    if type(document["arrays"]) is not dict:
        raise ValueError("Manifest arrays must be a named mapping")
    metadata = SnapshotMetadata.from_dict(document["snapshot"])
    arrays = {
        name: ArrayDescriptor.from_dict(name, value)
        for name, value in document["arrays"].items()
    }
    manifest_bytes(metadata, arrays)
    return metadata, arrays


def write_manifest(
    directory: Path, metadata: SnapshotMetadata, arrays: Mapping[str, ArrayDescriptor]
) -> str:
    payload = manifest_bytes(metadata, arrays)
    write_bytes(directory / "manifest.json", payload)
    return sha256(payload).hexdigest()
