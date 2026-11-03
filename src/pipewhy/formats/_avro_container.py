"""Validate Avro object-container framing before datum decoding."""

from __future__ import annotations

from collections.abc import Generator
from io import BytesIO
import json
import sys
from typing import TYPE_CHECKING, BinaryIO, cast
import zlib

if TYPE_CHECKING:
    from avro.io import BinaryDecoder

from pipewhy.formats.avro_schema import AvroLimits, AvroSchema


class AvroContainerError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class _HeaderStream:
    def __init__(self, source: BinaryIO, maximum: int):
        self.source = source
        self.maximum = maximum

    def read(self, size: int) -> bytes:
        if size < 0 or self.source.tell() + size > self.maximum:
            raise AvroContainerError("AVRO_METADATA_LIMIT")
        return self.source.read(size)

    def tell(self) -> int:
        return self.source.tell()

    def seek(self, offset: int, whence: int = 0) -> int:
        return self.source.seek(offset, whence)


def _header_read(decoder: BinaryDecoder, size: int, limits: AvroLimits) -> bytes:
    position = decoder.reader.tell()
    if size < 0 or position + size > limits.metadata_bytes:
        raise AvroContainerError("AVRO_METADATA_LIMIT")
    return decoder.read(size)


def _header_blob(decoder: BinaryDecoder, limits: AvroLimits) -> bytes:
    size = decoder.read_long()
    if size < 0:
        raise AvroContainerError("AVRO_INPUT_INVALID")
    return _header_read(decoder, size, limits)


def _schema_depth(value: object, maximum: int) -> None:
    pending = [(value, 1)]
    while pending:
        node, depth = pending.pop()
        if depth > maximum:
            raise AvroContainerError("AVRO_SCHEMA_DEPTH_LIMIT")
        if type(node) is dict:
            pending.extend((child, depth + 1) for child in node.values())
        elif type(node) is list:
            pending.extend((child, depth + 1) for child in node)


def _header(
    decoder: BinaryDecoder, schema: AvroSchema, limits: AvroLimits
) -> tuple[bytes, str]:
    if _header_read(decoder, 4, limits) != b"Obj\x01":
        raise AvroContainerError("AVRO_INVALID_HEADER")
    metadata: dict[str, bytes] = {}
    entries = 0
    while True:
        count = decoder.read_long()
        if count == 0:
            break
        block_size = None
        if count < 0:
            count = -count
            block_size = decoder.read_long()
            if block_size < 0 or block_size > limits.metadata_bytes:
                raise AvroContainerError("AVRO_METADATA_LIMIT")
        if count > limits.metadata_entries - entries:
            raise AvroContainerError("AVRO_METADATA_LIMIT")
        start = decoder.reader.tell()
        for _ in range(count):
            key = _header_blob(decoder, limits).decode("utf-8")
            value = _header_blob(decoder, limits)
            if key in metadata:
                raise AvroContainerError("AVRO_METADATA_DUPLICATE")
            metadata[key] = value
            entries += 1
        if block_size is not None and decoder.reader.tell() - start != block_size:
            raise AvroContainerError("AVRO_INPUT_INVALID")
    sync = _header_read(decoder, 16, limits)
    if "avro.schema" not in metadata:
        raise AvroContainerError("AVRO_SCHEMA_MISSING")
    if any(
        key.startswith("avro.") and key not in ("avro.schema", "avro.codec")
        for key in metadata
    ):
        raise AvroContainerError("AVRO_METADATA_UNSUPPORTED")
    writer = metadata["avro.schema"]
    if len(writer) > limits.schema_bytes:
        raise AvroContainerError("AVRO_SCHEMA_LIMIT")
    candidate = AvroSchema(
        writer.decode("utf-8"),
        schema.fields,
        schema.codecs,
        schema.allow_apache_legacy_deflate,
    )
    if candidate.identity != schema.identity:
        raise AvroContainerError("AVRO_SCHEMA_MISMATCH")
    parsed = json.loads(candidate.writer_schema)
    _schema_depth(parsed, limits.schema_depth)
    if len(parsed["fields"]) > limits.field_count:
        raise AvroContainerError("AVRO_FIELD_COUNT_LIMIT")
    codec = metadata.get("avro.codec", b"null").decode("utf-8")
    if codec not in schema.codecs:
        raise AvroContainerError("AVRO_CODEC_UNSUPPORTED")
    return sync, codec


def _inflate(data: bytes, schema: AvroSchema, maximum: int) -> bytes:
    decoder = zlib.decompressobj(-15)
    output = decoder.decompress(data, min(maximum + 1, sys.maxsize))
    if len(output) > maximum:
        raise AvroContainerError("AVRO_DECOMPRESSED_BLOCK_LIMIT")
    if not decoder.eof or decoder.unconsumed_tail:
        raise AvroContainerError("AVRO_INPUT_INVALID")
    if decoder.unused_data:
        expected = zlib.adler32(output).to_bytes(4, "big")[:3]
        if not schema.allow_apache_legacy_deflate or decoder.unused_data != expected:
            raise AvroContainerError("AVRO_INPUT_INVALID")
    return output


def read_blocks(
    source: BinaryIO, *, schema: AvroSchema, limits: AvroLimits
) -> Generator[tuple[int, BinaryIO]]:
    """Yield provisional blocks whose framing and decompression are validated."""
    if type(schema) is not AvroSchema or type(limits) is not AvroLimits:
        raise TypeError("Avro container requires its schema and limits")
    try:
        from avro.errors import AvroException
        from avro.io import BinaryDecoder
    except ImportError:
        raise AvroContainerError("AVRO_CAPABILITY_UNAVAILABLE") from None
    try:
        source.seek(0, 2)
        size = source.tell()
        if size > limits.source_bytes:
            raise AvroContainerError("AVRO_SOURCE_LIMIT")
        source.seek(0)
        header_source = _HeaderStream(source, limits.metadata_bytes)
        sync, codec = _header(
            BinaryDecoder(cast(BinaryIO, header_source)), schema, limits
        )
        decoder = BinaryDecoder(source)
        total = 0
        while source.tell() < size:
            count = decoder.read_long()
            length = decoder.read_long()
            if count <= 0 or length < 0:
                raise AvroContainerError("AVRO_INPUT_INVALID")
            if count > limits.block_records or count > limits.max_records - total:
                raise AvroContainerError("AVRO_RECORD_LIMIT")
            if length > limits.compressed_block_bytes:
                raise AvroContainerError("AVRO_COMPRESSED_BLOCK_LIMIT")
            content = decoder.read(length)
            if decoder.read(16) != sync:
                raise AvroContainerError("AVRO_SYNC_MISMATCH")
            if codec == "deflate":
                content = _inflate(content, schema, limits.decompressed_block_bytes)
            elif len(content) > limits.decompressed_block_bytes:
                raise AvroContainerError("AVRO_DECOMPRESSED_BLOCK_LIMIT")
            total += count
            yield count, BytesIO(content)
    except AvroContainerError:
        raise
    except (
        AvroException,
        UnicodeError,
        OSError,
        ValueError,
        OverflowError,
        zlib.error,
        RecursionError,
    ):
        raise AvroContainerError("AVRO_INPUT_INVALID") from None
