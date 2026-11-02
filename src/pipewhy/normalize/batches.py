"""Borrow and validate flat C2 frames independently of a compute backend."""

from collections.abc import Buffer
from typing import NamedTuple

from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.scalars import TypeCode


class RecordBatch(NamedTuple):
    profile_id: str
    words: Buffer
    offsets: Buffer
    lengths: Buffer


def validate_batch_limits(record_limit: int, word_limit: int) -> None:
    for value, label in ((record_limit, "record_limit"), (word_limit, "word_limit")):
        if type(value) is not int or value < 1:
            raise ValueError(f"C2 {label} must be a positive integer")


def uint64_words(source: Buffer, *, label: str = "C2 record buffers") -> memoryview:
    view = IntegerView(source)
    if view.dtype != "uint64":
        raise TypeError(f"{label} must be uint64")
    return view.buffer


def validate_record_words(source: Buffer) -> memoryview:
    words = uint64_words(source, label="C2 record words")
    if len(words) < 3 or words[0] != 1 or words[1] != 2:
        raise ValueError("Unsupported C2 record header")
    cursor, previous = 3, -1
    for _ in range(words[2]):
        if len(words) - cursor < 3:
            raise ValueError("C2 field header exceeds record bounds")
        identifier, kind, length = words[cursor : cursor + 3]
        if not previous < identifier < NULL_ID:
            raise ValueError("C2 field IDs must be unique, ordered and non-sentinel")
        TypeCode(kind)
        cursor += 3
        if length > len(words) - cursor:
            raise ValueError("C2 field payload exceeds record bounds")
        cursor += length
        previous = identifier
    if cursor != len(words):
        raise ValueError("C2 record contains trailing words")
    return words


def batch_views(
    words: Buffer, offsets: Buffer, lengths: Buffer
) -> tuple[memoryview, memoryview, memoryview]:
    """Validate every bounded record before returning borrowed uint64 views."""
    pool, starts, sizes = (
        uint64_words(words),
        uint64_words(offsets),
        uint64_words(lengths),
    )
    if len(starts) != len(sizes):
        raise ValueError("C2 record offsets and lengths must align")
    for offset, length in zip(starts, sizes, strict=True):
        if offset > len(pool) or length > len(pool) - offset:
            raise ValueError("C2 record slice exceeds pool bounds")
        validate_record_words(pool[offset : offset + length])
    return pool, starts, sizes
