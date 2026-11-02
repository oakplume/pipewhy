"""Staged local snapshot publication with verified, read-only reopening."""

from collections.abc import Buffer, Mapping
from hashlib import sha256
import os
from pathlib import Path
from types import MappingProxyType
from typing import NamedTuple
from uuid import uuid4

from pipewhy.snapshots.arrays import (
    StorageIntegrityError,
    capture_array,
    read_array,
    write_bytes,
)
from pipewhy.snapshots.manifest import (
    SnapshotMetadata,
    _fields,
    canonical_json,
    decode_json,
    manifest_bytes,
    parse_manifest,
    snapshot_id,
    write_manifest,
)


class Snapshot(NamedTuple):
    metadata: SnapshotMetadata
    arrays: Mapping[str, memoryview]


class IncompleteAttempt(NamedTuple):
    path: Path
    snapshot_id: str | None
    phase: str
    error: str | None


def _sync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _intent(directory: Path):
    if directory.is_symlink() or not directory.is_dir():
        raise StorageIntegrityError("Snapshot attempt is not an owned directory")
    path = directory / "intent.json"
    if path.is_symlink():
        raise StorageIntegrityError("Snapshot intent is a symbolic link")
    intent = decode_json(path.read_bytes())
    _fields(
        intent, {"format", "version", "snapshot_id", "attempt_id"}, "staging intent"
    )
    if (
        intent["format"] != "pipewhy.staging"
        or type(intent["version"]) is not int
        or intent["version"] != 1
    ):
        raise ValueError("Unsupported snapshot staging intent")
    snapshot_id(intent["snapshot_id"])
    snapshot_id(intent["attempt_id"])
    return intent


def _read_package(directory: Path, expected_id: str) -> Snapshot:
    intent = _intent(directory)
    if intent["snapshot_id"] != expected_id:
        raise StorageIntegrityError("Snapshot intent identity mismatch")
    manifest_path, marker_path = (
        directory / "manifest.json",
        directory / "complete.sha256",
    )
    if manifest_path.is_symlink() or marker_path.is_symlink():
        raise StorageIntegrityError("Snapshot metadata is a symbolic link")
    payload = manifest_path.read_bytes()
    marker = marker_path.read_bytes()
    if marker != sha256(payload).hexdigest().encode("ascii") + b"\n":
        raise StorageIntegrityError("Snapshot manifest checksum mismatch")
    metadata, descriptors = parse_manifest(payload)
    if metadata.snapshot_id != expected_id:
        raise StorageIntegrityError("Snapshot manifest identity mismatch")
    expected_files = {"intent.json", "manifest.json", "complete.sha256"} | {
        descriptor.filename for descriptor in descriptors.values()
    }
    if {path.name for path in directory.iterdir()} != expected_files:
        raise StorageIntegrityError("Snapshot file inventory mismatch")
    arrays = {
        name: read_array(directory, descriptor)
        for name, descriptor in descriptors.items()
    }
    return Snapshot(metadata, MappingProxyType(arrays))


class LocalSnapshotStore:
    """Publish on a local filesystem; preserve failed attempts for explicit inspection."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).resolve()
        self.snapshots = self.root / "snapshots"
        self.staging = self.root / "staging"
        for directory in (self.snapshots, self.staging):
            if directory.is_symlink():
                raise StorageIntegrityError(
                    "Snapshot store directories cannot be symbolic links"
                )
            directory.mkdir(parents=True, exist_ok=True)

    def publish(
        self, metadata: SnapshotMetadata, arrays: Mapping[str, Buffer]
    ) -> Snapshot:
        final = self.snapshots / snapshot_id(metadata.snapshot_id)
        if final.exists() or final.is_symlink():
            raise FileExistsError(
                f"Snapshot is already published: {metadata.snapshot_id}"
            )
        if metadata.parent_id is not None:
            self.open(metadata.parent_id)
        prepared = {
            name: capture_array(name, source) for name, source in arrays.items()
        }
        descriptors = {name: descriptor for name, (descriptor, _) in prepared.items()}
        manifest_bytes(metadata, descriptors)
        attempt_id = uuid4().hex
        attempt = self.staging / attempt_id
        attempt.mkdir()
        intent = {
            "format": "pipewhy.staging",
            "version": 1,
            "snapshot_id": metadata.snapshot_id,
            "attempt_id": attempt_id,
        }
        write_bytes(attempt / "intent.json", canonical_json(intent))
        for descriptor, payload in prepared.values():
            write_bytes(attempt / descriptor.filename, payload)
        checksum = write_manifest(attempt, metadata, descriptors)
        for descriptor in descriptors.values():
            read_array(attempt, descriptor)
        write_bytes(attempt / "complete.sha256", checksum.encode("ascii") + b"\n")
        _read_package(attempt, metadata.snapshot_id)
        _sync_directory(attempt)
        os.rename(attempt, final)
        _sync_directory(self.snapshots)
        _sync_directory(self.staging)
        return self.open(metadata.snapshot_id)

    def open(self, identifier: str) -> Snapshot:
        identifier = snapshot_id(identifier)
        directory = self.snapshots / identifier
        if not directory.exists():
            raise FileNotFoundError(f"Snapshot is not published: {identifier}")
        return _read_package(directory, identifier)

    def list_snapshots(self) -> tuple[str, ...]:
        identifiers = []
        for directory in sorted(self.snapshots.iterdir()):
            identifiers.append(self.open(directory.name).metadata.snapshot_id)
        return tuple(identifiers)

    def inspect_incomplete(self) -> tuple[IncompleteAttempt, ...]:
        results = []
        for directory in sorted(self.staging.iterdir()):
            identifier = None
            try:
                intent = _intent(directory)
                identifier = intent["snapshot_id"]
                if intent["attempt_id"] != directory.name:
                    raise StorageIntegrityError("Staging attempt identity mismatch")
                phase = "STAGING"
                if (directory / "complete.sha256").exists():
                    _read_package(directory, identifier)
                    phase = "VALIDATED"
                result = IncompleteAttempt(directory, identifier, phase, None)
            except OSError as error:
                result = IncompleteAttempt(
                    directory, identifier, "UNAVAILABLE", str(error)
                )
            except (ValueError, TypeError, KeyError) as error:
                result = IncompleteAttempt(directory, identifier, "INVALID", str(error))
            results.append(result)
        return tuple(results)
