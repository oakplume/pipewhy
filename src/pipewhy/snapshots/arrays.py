"""C5 integer payloads: owned little-endian bytes with full SHA-256 metadata."""

from collections.abc import Buffer, Mapping
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
from types import MappingProxyType
from typing import Literal

from pipewhy.model.arrays import IntegerView
from pipewhy.model.identities import require_sha256
from pipewhy.model.tables import NULL_ID

type IntegerFormat = Literal["b", "B", "h", "H", "i", "I", "q", "Q"]

DTYPES: Mapping[str, tuple[IntegerFormat, int]] = MappingProxyType(
    {
        "int8": ("b", 1),
        "uint8": ("B", 1),
        "int16": ("h", 2),
        "uint16": ("H", 2),
        "int32": ("i", 4),
        "uint32": ("I", 4),
        "int64": ("q", 8),
        "uint64": ("Q", 8),
    }
)


class StorageIntegrityError(ValueError):
    """Stored bytes failed a declared size or checksum check."""


def uint64_text(value: object) -> int:
    if type(value) is not str or not value.isascii() or not value.isdecimal():
        raise ValueError("Stored uint64 metadata must be decimal strings")
    result = int(value)
    if result > NULL_ID:
        raise ValueError("Stored uint64 metadata exceeds uint64")
    return result


@dataclass(frozen=True)
class ArrayDescriptor:
    name: str
    dtype: str
    count: int
    byte_length: int
    checksum: str

    def __post_init__(self):
        if (
            type(self.name) is not str
            or re.fullmatch(r"[a-z][a-z0-9_]{0,63}", self.name) is None
        ):
            raise ValueError(
                "Array names must be lowercase ASCII identifiers of 1-64 characters"
            )
        if type(self.dtype) is not str or self.dtype not in DTYPES:
            raise ValueError("Unsupported stored integer dtype")
        for value in (self.count, self.byte_length):
            if type(value) is not int or not 0 <= value <= NULL_ID:
                raise ValueError("Array count and byte length must be uint64")
        if self.byte_length != self.count * DTYPES[self.dtype][1]:
            raise ValueError("Array count, dtype and byte length disagree")
        require_sha256(self.checksum, "Array checksum")

    @property
    def filename(self) -> str:
        return f"array-{self.name}.bin"

    def to_dict(self) -> dict[str, str]:
        return {
            "file": self.filename,
            "dtype": self.dtype,
            "count": str(self.count),
            "byte_length": str(self.byte_length),
            "endianness": "little",
            "sha256": self.checksum,
        }

    @classmethod
    def from_dict(cls, name: str, metadata) -> ArrayDescriptor:
        if type(metadata) is not dict or set(metadata) != {
            "file",
            "dtype",
            "count",
            "byte_length",
            "endianness",
            "sha256",
        }:
            raise ValueError("Array metadata field set is unsupported")
        if metadata["endianness"] != "little":
            raise ValueError("Only little-endian snapshot payloads are supported")
        descriptor = cls(
            name,
            metadata["dtype"],
            uint64_text(metadata["count"]),
            uint64_text(metadata["byte_length"]),
            metadata["sha256"],
        )
        if metadata["file"] != descriptor.filename:
            raise ValueError("Payload filename does not match its array name")
        return descriptor


def write_bytes(path: Path, payload: bytes) -> None:
    """Create exclusively and sync contents; failed writes remain visible for inspection."""
    with path.open("xb") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())


def capture_array(name: str, source: Buffer) -> tuple[ArrayDescriptor, bytes]:
    view = IntegerView(source)
    payload = view.buffer.cast("B").tobytes()
    descriptor = ArrayDescriptor(
        name, view.dtype, view.length, len(payload), sha256(payload).hexdigest()
    )
    return descriptor, payload


def write_array(directory: Path, name: str, source: Buffer) -> ArrayDescriptor:
    descriptor, payload = capture_array(name, source)
    write_bytes(directory / descriptor.filename, payload)
    return descriptor


def read_array(directory: Path, descriptor: ArrayDescriptor) -> memoryview:
    path = directory / descriptor.filename
    if path.is_symlink():
        raise StorageIntegrityError(f"Snapshot payload is a symbolic link: {path.name}")
    if path.stat().st_size != descriptor.byte_length:
        raise StorageIntegrityError(f"Snapshot payload size mismatch: {path.name}")
    payload = path.read_bytes()
    if (
        len(payload) != descriptor.byte_length
        or sha256(payload).hexdigest() != descriptor.checksum
    ):
        raise StorageIntegrityError(
            f"Snapshot payload checksum or size mismatch: {path.name}"
        )
    return IntegerView(memoryview(payload).cast(DTYPES[descriptor.dtype][0])).buffer
