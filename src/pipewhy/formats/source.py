"""Read a bounded local source under an explicit content identity."""

from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager
from hashlib import sha256
import io
import os
from pathlib import Path
import re
import stat
from typing import BinaryIO


class SourceError(ValueError):
    """A source validation failure with a stable reason code."""

    def __init__(self, reason: str, message: str):
        if (
            type(reason) is not str
            or re.fullmatch(r"SOURCE_[A-Z][A-Z0-9_]{0,63}", reason) is None
        ):
            raise ValueError("Source failure reason must be a stable category")
        self.reason = reason
        super().__init__(message)


class LocalSourceError(SourceError):
    """A local-source validation failure."""


SourceOpener = Callable[[str, int], AbstractContextManager[BinaryIO]]


@contextmanager
def open_verified_source(
    source: Path | SourceOpener, *, sha256_hex: str, byte_limit: int
) -> Generator[BinaryIO]:
    """Open a source whose owner verifies its digest and byte limit on exit."""
    if type(sha256_hex) is not str or re.fullmatch(r"[0-9a-f]{64}", sha256_hex) is None:
        raise SourceError(
            "SOURCE_INVALID_CONFIGURATION",
            "Source version must be a lowercase SHA-256 digest",
        )
    if type(byte_limit) is not int or byte_limit < 1:
        raise SourceError(
            "SOURCE_INVALID_CONFIGURATION",
            "Source byte limit must be a positive integer",
        )
    if isinstance(source, Path):
        manager = verified_local_file(
            source, sha256_hex=sha256_hex, byte_limit=byte_limit
        )
    elif callable(source):
        manager = source(sha256_hex, byte_limit)
    else:
        raise TypeError("Source must be a path or a verified source opener")
    pending_error: BaseException | None = None
    with manager as stream:
        try:
            yield stream
        except BaseException as error:
            pending_error = error
            raise
    if pending_error is not None:
        raise pending_error


class _BoundedLocal(io.RawIOBase):
    def __init__(self, source: BinaryIO, limit: int):
        self._source = source
        self._limit = limit

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._source.tell()

    def seek(self, offset: int, whence: int = 0) -> int:
        position = self._source.seek(offset, whence)
        if position > self._limit:
            raise LocalSourceError(
                "SOURCE_LIMIT", "Local source seek exceeds the byte limit"
            )
        return position

    def readinto(self, buffer) -> int:
        view = memoryview(buffer).cast("B")
        remaining = self._limit - self._source.tell()
        if remaining < 0:
            raise LocalSourceError(
                "SOURCE_LIMIT", "Local source position exceeds the byte limit"
            )
        chunk = self._source.read(min(len(view), remaining + 1))
        count = len(chunk)
        if count > remaining:
            raise LocalSourceError(
                "SOURCE_LIMIT", "Local source exceeds the byte limit"
            )
        view[:count] = chunk
        return count


def _identity(status: os.stat_result) -> tuple[int, int, int, int]:
    return (status.st_dev, status.st_ino, status.st_size, status.st_mtime_ns)


def _check_path(path: Path, identity: tuple[int, int, int, int]) -> None:
    try:
        current = path.lstat()
    except FileNotFoundError:
        raise LocalSourceError(
            "SOURCE_CHANGED", "Local source path disappeared during reading"
        ) from None
    if not stat.S_ISREG(current.st_mode) or _identity(current) != identity:
        raise LocalSourceError(
            "SOURCE_CHANGED", "Local source path changed during reading"
        )


def _verify(source: BinaryIO, digest: str, limit: int) -> tuple[int, int, int, int]:
    status = os.fstat(source.fileno())
    if not stat.S_ISREG(status.st_mode):
        raise LocalSourceError(
            "SOURCE_UNSUPPORTED", "Local source must be a regular file"
        )
    identity = _identity(status)
    if status.st_size > limit:
        raise LocalSourceError("SOURCE_LIMIT", "Local source exceeds the byte limit")
    source.seek(0)
    checksum = sha256()
    total = 0
    while chunk := source.read(min(1024 * 1024, limit - total + 1)):
        total += len(chunk)
        if total > limit:
            raise LocalSourceError(
                "SOURCE_LIMIT", "Local source exceeds the byte limit"
            )
        checksum.update(chunk)
    if total != status.st_size:
        raise LocalSourceError(
            "SOURCE_CHANGED", "Local source size changed during verification"
        )
    if checksum.hexdigest() != digest:
        raise LocalSourceError(
            "SOURCE_VERSION_MISMATCH", "Local source content does not match its version"
        )
    if _identity(os.fstat(source.fileno())) != identity:
        raise LocalSourceError(
            "SOURCE_CHANGED", "Local source changed during verification"
        )
    source.seek(0)
    return identity


@contextmanager
def verified_local_file(
    path: Path, *, sha256_hex: str, byte_limit: int
) -> Generator[BinaryIO]:
    """Own a file handle and verify its bytes before and after the caller reads."""
    if not isinstance(path, Path):
        raise TypeError("Local source path must be a pathlib.Path")
    if type(byte_limit) is not int or byte_limit < 1:
        raise LocalSourceError(
            "SOURCE_INVALID_CONFIGURATION",
            "Local source byte limit must be a positive integer",
        )
    if type(sha256_hex) is not str or re.fullmatch(r"[0-9a-f]{64}", sha256_hex) is None:
        raise LocalSourceError(
            "SOURCE_INVALID_CONFIGURATION",
            "Local source version must be a lowercase SHA-256 digest",
        )
    initial = path.lstat()
    if not stat.S_ISREG(initial.st_mode):
        raise LocalSourceError(
            "SOURCE_UNSUPPORTED", "Local source must be a regular file, not a symlink"
        )
    with path.open("rb") as source:
        identity = _verify(source, sha256_hex, byte_limit)
        if identity != _identity(initial):
            raise LocalSourceError(
                "SOURCE_CHANGED", "Local source changed before reading"
            )
        _check_path(path, identity)
        with io.BufferedReader(_BoundedLocal(source, byte_limit)) as bounded:
            yield bounded
            if bounded.closed:
                raise LocalSourceError(
                    "SOURCE_CLOSED",
                    "Local source handle was closed before verification",
                )
        try:
            final_identity = _verify(source, sha256_hex, byte_limit)
        except LocalSourceError as error:
            if error.reason == "SOURCE_VERSION_MISMATCH":
                raise LocalSourceError(
                    "SOURCE_CHANGED", "Local source changed during reading"
                ) from error
            raise
        if final_identity != identity:
            raise LocalSourceError(
                "SOURCE_CHANGED", "Local source changed during reading"
            )
        _check_path(path, identity)
