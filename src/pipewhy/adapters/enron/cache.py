"""Bounded downloads of immutable Hugging Face revisions with verified local reuse."""

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import stat
import tempfile
from typing import BinaryIO
from urllib.error import URLError
from urllib.request import urlopen

from pipewhy.snapshots.manifest import canonical_json, decode_json

REPOSITORY = "corbt/enron-emails"
SOURCE_LIMIT = 512 * 1024 * 1024
METADATA_LIMIT = 4 * 1024 * 1024
CHUNK_BYTES = 1024 * 1024
_BASE = "https://huggingface.co"
_SHARD = re.compile(r"data/train-([0-9]{5})-of-([0-9]{5})\.parquet")


def _revision(value: str) -> None:
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{40}", value) is None:
        raise ValueError("Enron requires a full lowercase 40-character Git revision")


def _positive(value: int, label: str) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{label} must be a positive integer")


@dataclass(frozen=True)
class SourceFile:
    path: str
    size: int
    sha256: str

    def __post_init__(self):
        if type(self.path) is not str or _SHARD.fullmatch(self.path) is None:
            raise ValueError("Unsupported Enron train shard path")
        _positive(self.size, "Source file size")
        if (
            type(self.sha256) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.sha256) is None
        ):
            raise ValueError("Source file requires a lowercase SHA256 digest")


@dataclass(frozen=True)
class SourceManifest:
    revision: str
    expected_records: int
    files: tuple[SourceFile, ...]

    def __post_init__(self):
        _revision(self.revision)
        _positive(self.expected_records, "Expected record count")
        if (
            type(self.files) is not tuple
            or not self.files
            or any(type(item) is not SourceFile for item in self.files)
        ):
            raise ValueError(
                "Source manifest requires an immutable nonempty shard tuple"
            )
        expected = tuple(
            f"data/train-{index:05d}-of-{len(self.files):05d}.parquet"
            for index in range(len(self.files))
        )
        if tuple(item.path for item in self.files) != expected:
            raise ValueError("Enron shards must be complete, unique and ordered")

    def to_bytes(self) -> bytes:
        return canonical_json(
            {
                "format": "pipewhy.enron-source",
                "version": 1,
                "repository": REPOSITORY,
                "revision": self.revision,
                "expected_records": self.expected_records,
                "files": [
                    {"path": item.path, "size": item.size, "sha256": item.sha256}
                    for item in self.files
                ],
            }
        )

    @classmethod
    def from_bytes(cls, payload: bytes) -> SourceManifest:
        document = decode_json(payload)
        if (
            type(document) is not dict
            or set(document)
            != {
                "format",
                "version",
                "repository",
                "revision",
                "expected_records",
                "files",
            }
            or document["format"] != "pipewhy.enron-source"
            or type(document["version"]) is not int
            or document["version"] != 1
            or document["repository"] != REPOSITORY
            or type(document["files"]) is not list
        ):
            raise ValueError("Unsupported Enron source manifest")
        files = []
        for item in document["files"]:
            if type(item) is not dict or set(item) != {"path", "size", "sha256"}:
                raise ValueError("Unsupported Enron source file descriptor")
            files.append(SourceFile(item["path"], item["size"], item["sha256"]))
        return cls(document["revision"], document["expected_records"], tuple(files))


@dataclass(frozen=True)
class EnronConfiguration:
    """Construction validates configuration without making network requests."""

    cache: Path
    revision: str
    offline: bool = False
    source_limit: int = SOURCE_LIMIT
    metadata_limit: int = METADATA_LIMIT

    def __post_init__(self):
        if not isinstance(self.cache, Path):
            raise ValueError("Enron cache must be an explicit filesystem path")
        _revision(self.revision)
        if type(self.offline) is not bool:
            raise ValueError("Offline must be a boolean")
        _positive(self.source_limit, "Compressed source limit")
        _positive(self.metadata_limit, "Metadata response limit")


@dataclass(frozen=True)
class PinnedSource:
    directory: Path
    manifest: SourceManifest

    @property
    def paths(self) -> tuple[Path, ...]:
        return tuple(
            self.directory / Path(item.path).name for item in self.manifest.files
        )


def _metadata(url: str, limit: int):
    with urlopen(url, timeout=60) as response:
        if response.headers.get("Link"):
            raise ValueError("Paginated Enron metadata is not supported")
        payload = response.read(limit + 1)
    if len(payload) > limit:
        raise ValueError("Enron metadata exceeds the configured response limit")
    return decode_json(payload)


def _fetch_manifest(configuration: EnronConfiguration) -> SourceManifest:
    revision = configuration.revision
    prefix = f"{_BASE}/api/datasets/{REPOSITORY}"
    metadata = _metadata(f"{prefix}/revision/{revision}", configuration.metadata_limit)
    if (
        type(metadata) is not dict
        or metadata.get("sha") != revision
        or metadata.get("id") != REPOSITORY
    ):
        raise ValueError(
            "Upstream Enron metadata does not match the requested revision"
        )
    try:
        card = metadata["cardData"]
        info = card["dataset_info"]
        splits = info["splits"]
        configs = card["configs"]
        if (
            len(configs) != 1
            or configs[0]["config_name"] != "default"
            or configs[0]["data_files"] != [{"split": "train", "path": "data/train-*"}]
            or len(splits) != 1
        ):
            raise ValueError("Unsupported Enron configuration or splits")
        split = splits[0]
        if split["name"] != "train":
            raise ValueError("Unsupported Enron split")
        expected_records = split["num_examples"]
    except (KeyError, TypeError, IndexError) as error:
        raise ValueError("Missing Enron default/train record metadata") from error
    tree = _metadata(
        f"{prefix}/tree/{revision}/data?expand=true", configuration.metadata_limit
    )
    if type(tree) is not list:
        raise ValueError("Unsupported Enron shard metadata")
    files = []
    for item in tree:
        try:
            if item["type"] != "file" or item["size"] != item["lfs"]["size"]:
                raise ValueError("Unsupported Enron shard storage layout")
            files.append(SourceFile(item["path"], item["size"], item["lfs"]["oid"]))
        except (KeyError, TypeError) as error:
            raise ValueError("Missing Enron shard identity metadata") from error
    return SourceManifest(
        revision, expected_records, tuple(sorted(files, key=lambda item: item.path))
    )


def _regular(path: Path) -> bool:
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(mode):
        raise ValueError("Enron cache entries must be regular files, never symlinks")
    return True


def _identity(status: os.stat_result) -> tuple[int, int, int, int]:
    # Windows lstat/fstat disagree on ctime semantics; content is checked by SHA256.
    return (
        status.st_dev,
        status.st_ino,
        status.st_size,
        status.st_mtime_ns,
    )


def _verify_handle(source: BinaryIO, expected: SourceFile) -> tuple[int, int, int, int]:
    identity = _identity(os.fstat(source.fileno()))
    source.seek(0)
    digest = sha256()
    count = 0
    while chunk := source.read(CHUNK_BYTES):
        count += len(chunk)
        if count > expected.size:
            raise ValueError(f"Enron shard size mismatch: {expected.path}")
        digest.update(chunk)
    if count != expected.size or digest.hexdigest() != expected.sha256:
        raise ValueError(f"Enron shard integrity mismatch: {expected.path}")
    if _identity(os.fstat(source.fileno())) != identity:
        raise ValueError(f"Enron shard changed during verification: {expected.path}")
    source.seek(0)
    return identity


def _verify(path: Path, expected: SourceFile) -> None:
    if not _regular(path):
        raise FileNotFoundError(f"Pinned Enron shard is unavailable: {expected.path}")
    with path.open("rb") as source:
        identity = _verify_handle(source, expected)
        if _identity(path.lstat()) != identity:
            raise ValueError(
                f"Enron shard path changed during verification: {expected.path}"
            )


@contextmanager
def verified_file(path: Path, expected: SourceFile) -> Generator[BinaryIO]:
    """Own a verified handle and check both its contents and path after a full read."""
    if not _regular(path):
        raise FileNotFoundError(f"Pinned Enron shard is unavailable: {expected.path}")
    with path.open("rb") as source:
        identity = _verify_handle(source, expected)
        if _identity(path.lstat()) != identity:
            raise ValueError(
                f"Enron shard path changed before reading: {expected.path}"
            )
        yield source
        if (
            _verify_handle(source, expected) != identity
            or _identity(path.lstat()) != identity
        ):
            raise ValueError(f"Enron shard changed while reading: {expected.path}")


def _publish(temporary: Path, target: Path) -> None:
    # Hard-link publication cannot replace an existing cache identity in a race.
    os.link(temporary, target)


def _download(directory: Path, revision: str, expected: SourceFile) -> None:
    target = directory / Path(expected.path).name
    descriptor, name = tempfile.mkstemp(
        prefix=".download-", suffix=".partial", dir=directory
    )
    temporary = Path(name)
    try:
        digest = sha256()
        count = 0
        with os.fdopen(descriptor, "wb") as output:
            url = f"{_BASE}/datasets/{REPOSITORY}/resolve/{revision}/{expected.path}?download=true"
            with urlopen(url, timeout=60) as response:
                while chunk := response.read(
                    min(CHUNK_BYTES, expected.size - count + 1)
                ):
                    count += len(chunk)
                    if count > expected.size:
                        raise ValueError(
                            f"Enron download exceeds declared size: {expected.path}"
                        )
                    digest.update(chunk)
                    output.write(chunk)
            if count != expected.size or digest.hexdigest() != expected.sha256:
                raise ValueError(f"Enron download integrity mismatch: {expected.path}")
            output.flush()
            os.fsync(output.fileno())
        try:
            _publish(temporary, target)
        except FileExistsError:
            _verify(target, expected)
    finally:
        temporary.unlink()


def _save_manifest(directory: Path, manifest: SourceManifest) -> None:
    descriptor, name = tempfile.mkstemp(
        prefix=".manifest-", suffix=".partial", dir=directory
    )
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(manifest.to_bytes())
            output.flush()
            os.fsync(output.fileno())
        target = directory / "manifest.json"
        try:
            _publish(temporary, target)
        except FileExistsError:
            if not _regular(target):
                raise ValueError("Conflicting cached Enron revision metadata")
            with target.open("rb") as source:
                existing = source.read(len(manifest.to_bytes()) + 1)
            if existing != manifest.to_bytes():
                raise ValueError("Conflicting cached Enron revision metadata")
    finally:
        temporary.unlink()


def prepare_source(configuration: EnronConfiguration) -> PinnedSource:
    """Verify the whole requested revision; offline mode never opens a URL.

    No file or complete manifest is published before its integrity is checked.
    Corrupt existing entries fail explicitly rather than being silently repaired.
    """
    directory = configuration.cache / configuration.revision
    if directory.is_symlink():
        raise ValueError("Enron revision cache must not be a symlink")
    manifest_path = directory / "manifest.json"
    try:
        cached_manifest = _regular(manifest_path)
        if cached_manifest:
            with manifest_path.open("rb") as source:
                payload = source.read(configuration.metadata_limit + 1)
            if len(payload) > configuration.metadata_limit:
                raise ValueError("Cached Enron metadata exceeds the configured limit")
            manifest = SourceManifest.from_bytes(payload)
        elif configuration.offline:
            raise FileNotFoundError(
                "Pinned Enron revision is not cached; offline preparation failed"
            )
        else:
            manifest = _fetch_manifest(configuration)
        if manifest.revision != configuration.revision:
            raise ValueError("Cached Enron metadata has a different revision")
        if sum(item.size for item in manifest.files) > configuration.source_limit:
            raise ValueError(
                "Enron revision exceeds the configured compressed source limit"
            )
        if len(manifest.to_bytes()) > configuration.metadata_limit:
            raise ValueError(
                "Enron source manifest exceeds the configured metadata limit"
            )
        directory.mkdir(parents=True, exist_ok=True)
        for item in manifest.files:
            path = directory / Path(item.path).name
            if _regular(path) or configuration.offline:
                _verify(path, item)
            else:
                _download(directory, manifest.revision, item)
        if not cached_manifest:
            _save_manifest(directory, manifest)
        return PinnedSource(directory, manifest)
    except (URLError, TimeoutError) as error:
        raise OSError(
            "Pinned Enron source request failed; check connectivity and revision access"
        ) from error
