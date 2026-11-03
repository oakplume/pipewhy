"""Inspect the bounded, uncompressed ORC postscript before native decoding."""

from dataclasses import dataclass
from typing import BinaryIO

from pipewhy.formats.orc_schema import OrcSchema


class OrcTailError(ValueError):
    pass


class OrcPhysicalTypeError(OrcTailError):
    pass


@dataclass(frozen=True)
class OrcTail:
    footer_bytes: int
    metadata_bytes: int
    compression: int
    compression_block_bytes: int


def _varint(data: bytes, position: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        if position >= len(data):
            raise OrcTailError("Truncated ORC postscript")
        byte = data[position]
        position += 1
        if shift == 63 and byte > 1:
            raise OrcTailError("Invalid ORC postscript integer")
        value |= (byte & 127) << shift
        if byte < 128:
            return value, position
    raise OrcTailError("Invalid ORC postscript integer")


def inspect_tail(
    source: BinaryIO, *, source_bytes: int, postscript_bytes: int, metadata_bytes: int
) -> OrcTail:
    source.seek(0, 2)
    size = source.tell()
    if size > source_bytes or size < 5:
        raise OrcTailError("Invalid ORC source size")
    source.seek(0)
    if source.read(3) != b"ORC":
        raise OrcTailError("Invalid ORC header")
    source.seek(-1, 2)
    length_byte = source.read(1)
    if len(length_byte) != 1:
        raise OrcTailError("Truncated ORC source")
    length = length_byte[0]
    if not length or length > postscript_bytes or length > size - 4:
        raise OrcTailError("Invalid ORC postscript size")
    source.seek(-length - 1, 2)
    raw = source.read(length)
    if len(raw) != length:
        raise OrcTailError("Truncated ORC postscript")
    values: dict[int, int | bytes] = {}
    position = 0
    while position < len(raw):
        key, position = _varint(raw, position)
        field, wire = key >> 3, key & 7
        if field == 0 or field in values:
            raise OrcTailError("Invalid ORC postscript field")
        if wire == 0:
            value, position = _varint(raw, position)
        elif wire == 2:
            count, position = _varint(raw, position)
            if count > len(raw) - position:
                raise OrcTailError("Truncated ORC postscript field")
            value = raw[position : position + count]
            position += count
        else:
            raise OrcTailError("Unsupported ORC postscript field")
        values[field] = value
    version = values.get(4)
    if type(version) is not bytes:
        raise OrcTailError("Unsupported ORC version")
    major, position = _varint(version, 0)
    minor, position = _varint(version, position)
    if (major, minor) != (0, 12) or position != len(version):
        raise OrcTailError("Unsupported ORC version")
    footer = values.get(1)
    compression = values.get(2, 0)
    block = values.get(3, 0)
    metadata = values.get(5, 0)
    if (
        type(footer) is not int
        or type(metadata) is not int
        or type(compression) is not int
        or type(block) is not int
        or values.get(8000) != b"ORC"
    ):
        raise OrcTailError("Invalid ORC postscript values")
    if footer + metadata > metadata_bytes or footer + metadata > size - length - 4:
        raise OrcTailError("ORC metadata exceeds its limit")
    if compression not in (0, 1):
        raise OrcTailError("Unsupported ORC compression")
    return OrcTail(footer, metadata, compression, block)


def _fields(data: bytes):
    position = 0
    while position < len(data):
        key, position = _varint(data, position)
        field, wire = key >> 3, key & 7
        if not field:
            raise OrcTailError("Invalid ORC footer field")
        if wire == 0:
            value, position = _varint(data, position)
        elif wire == 2:
            length, position = _varint(data, position)
            if length > len(data) - position:
                raise OrcTailError("Truncated ORC footer field")
            value = data[position : position + length]
            position += length
        elif wire in (1, 5):
            length = 8 if wire == 1 else 4
            if length > len(data) - position:
                raise OrcTailError("Truncated ORC footer field")
            value = data[position : position + length]
            position += length
        else:
            raise OrcTailError("Unsupported ORC footer field")
        yield field, wire, value


def _validate_types(raw_types: list[bytes], schema: OrcSchema) -> None:
    types = []
    for raw in raw_types:
        kind = None
        subtypes = []
        names = []
        extra = False
        for field, wire, value in _fields(raw):
            if field == 1 and wire == 0 and type(value) is int and kind is None:
                kind = value
            elif field == 2 and wire == 2 and isinstance(value, bytes):
                position = 0
                while position < len(value):
                    subtype, position = _varint(value, position)
                    subtypes.append(subtype)
            elif field == 2 and wire == 0 and type(value) is int:
                subtypes.append(value)
            elif field == 3 and wire == 2 and isinstance(value, bytes):
                try:
                    names.append(value.decode("utf-8"))
                except UnicodeDecodeError:
                    raise OrcTailError("Invalid ORC type name") from None
            elif field in (4, 5, 6) and wire == 0 and value == 0:
                pass
            else:
                extra = True
        types.append((kind, subtypes, names, extra))
    if not types:
        raise OrcTailError("Missing ORC type metadata")
    root_kind, indexes, names, extra = types[0]
    if (
        root_kind != 12
        or extra
        or len(indexes) != len(names)
        or len(set(names)) != len(names)
        or len(set(indexes)) != len(indexes)
        or any(index < 1 or index >= len(types) for index in indexes)
    ):
        raise OrcTailError("Invalid ORC root type")
    available = dict(zip(names, indexes, strict=True))
    for field in schema.fields:
        index = available.get(field.name)
        if index is None:
            continue
        kind, children, names, extra = types[index]
        if kind != (4 if field.kind == "int64" else 7) or children or names or extra:
            raise OrcPhysicalTypeError("Unsupported ORC selected physical type")


def inspect_footer(
    source: BinaryIO,
    tail: OrcTail,
    *,
    postscript_bytes: int,
    decoded_bytes: int,
    chunk_bytes: int,
    schema: OrcSchema | None = None,
) -> None:
    import zlib

    if tail.compression == 1 and not 0 < tail.compression_block_bytes <= chunk_bytes:
        raise OrcTailError("ORC compression chunk limit exceeded")
    source.seek(-1, 2)
    last = source.read(1)
    if len(last) != 1 or not 0 < last[0] <= postscript_bytes:
        raise OrcTailError("Invalid ORC postscript size")
    source.seek(-1 - last[0] - tail.footer_bytes, 2)
    encoded = source.read(tail.footer_bytes)
    if len(encoded) != tail.footer_bytes:
        raise OrcTailError("Truncated ORC footer")
    decoded = bytearray()
    if tail.compression == 0:
        if len(encoded) > decoded_bytes:
            raise OrcTailError("ORC footer limit exceeded")
        decoded.extend(encoded)
    else:
        position = 0
        while position < len(encoded):
            if len(encoded) - position < 3:
                raise OrcTailError("Truncated ORC compression header")
            header = int.from_bytes(encoded[position : position + 3], "little")
            position += 3
            size = header >> 1
            if not size or size > len(encoded) - position:
                raise OrcTailError("Invalid ORC compression chunk")
            chunk = encoded[position : position + size]
            position += size
            remaining = decoded_bytes - len(decoded)
            if header & 1:
                if len(chunk) > min(remaining, tail.compression_block_bytes):
                    raise OrcTailError("ORC footer limit exceeded")
                value = chunk
            else:
                decoder = zlib.decompressobj(-15)
                try:
                    value = decoder.decompress(
                        chunk, min(remaining, tail.compression_block_bytes) + 1
                    )
                except zlib.error:
                    raise OrcTailError("Invalid ORC compressed footer") from None
                if (
                    len(value) > min(remaining, tail.compression_block_bytes)
                    or not decoder.eof
                    or decoder.unused_data
                    or decoder.unconsumed_tail
                ):
                    raise OrcTailError("Invalid ORC compressed footer")
            decoded.extend(value)
    raw_types = []
    for field, wire, value in _fields(bytes(decoded)):
        if field in (10, 11) or field > 12 or (field == 12 and wire != 2):
            raise OrcTailError("Unsupported ORC encryption or footer extension")
        if field == 4:
            if wire != 2 or not isinstance(value, bytes):
                raise OrcTailError("Invalid ORC type metadata")
            raw_types.append(value)
        if field == 3:
            if wire != 2 or not isinstance(value, bytes):
                raise OrcTailError("Invalid ORC stripe metadata")
            if any(
                stripe_field in (6, 7) or stripe_field > 7
                for stripe_field, _, _ in _fields(value)
            ):
                raise OrcTailError("Unsupported ORC stripe encryption")

    if schema is not None:
        _validate_types(raw_types, schema)
