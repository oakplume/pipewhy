from io import BytesIO
from pathlib import Path

import pytest

from pipewhy.formats._orc_tail import OrcTail, OrcTailError, inspect_tail


def read(data, **limits):
    return inspect_tail(
        BytesIO(data),
        source_bytes=limits.get("source_bytes", 20000),
        postscript_bytes=limits.get("postscript_bytes", 255),
        metadata_bytes=limits.get("metadata_bytes", 1000),
    )


def test_independent_apache_java_fixture_has_bounded_tail():
    fixture = (
        Path(__file__).parents[1]
        / "fixtures"
        / "orc-apache"
        / "orc_index_int_string.orc"
    ).read_bytes()
    assert read(fixture) == OrcTail(99, 48, 1, 262144)
    with pytest.raises(OrcTailError, match="metadata"):
        read(fixture, metadata_bytes=146)
    with pytest.raises(OrcTailError, match="postscript size"):
        read(fixture, postscript_bytes=22)
    with pytest.raises(OrcTailError, match="source size"):
        read(fixture, source_bytes=len(fixture) - 1)


@pytest.mark.parametrize(
    "data", [b"", b"ORC\x00", b"bad\x01\x01", b"ORC\x80\x01", b"ORC\x00\x01"]
)
def test_invalid_tail_rejected(data):
    with pytest.raises(OrcTailError):
        read(data)


def encode_varint(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def field(number, value):
    if isinstance(value, bytes):
        return encode_varint(number * 8 + 2) + encode_varint(len(value)) + value
    return encode_varint(number * 8) + encode_varint(value)


def container(*fields):
    tail = b"".join(fields)
    return b"ORC" + b"\x00" * 12 + tail + bytes([len(tail)])


def good_fields():
    return (
        field(1, 4),
        field(2, 1),
        field(3, 1024),
        field(4, b"\x00\x0c"),
        field(5, 2),
        field(8000, b"ORC"),
    )


def test_valid_uncompressed_postscript_is_inspected_before_decoder():
    assert read(container(*good_fields())) == OrcTail(4, 2, 1, 1024)


@pytest.mark.parametrize(
    "extra", [field(1, 1), b"\x00", b"\x09" + b"\x00" * 8, b"\x80" * 10]
)
def test_postscript_rejects_ambiguous_or_invalid_fields(extra):
    with pytest.raises(OrcTailError):
        read(container(*good_fields(), extra))


@pytest.mark.parametrize(
    "index,replacement",
    [
        (0, field(1, 50)),
        (1, field(2, 5)),
        (3, field(4, b"\x00\x0b")),
        (5, field(8000, b"BAD")),
    ],
)
def test_postscript_rejects_incompatible_metadata(index, replacement):
    fields = list(good_fields())
    fields[index] = replacement
    with pytest.raises(OrcTailError):
        read(container(*fields))


def test_footer_screen_rejects_encryption_before_arrow_reads():
    from pipewhy.formats._orc_tail import OrcTail, inspect_footer

    footer = field(1, 3) + field(10, b"encryption")
    postscript = b"x"
    stream = BytesIO(b"ORC" + footer + postscript + b"\x01")
    with pytest.raises(OrcTailError, match="encryption"):
        inspect_footer(
            stream,
            OrcTail(len(footer), 0, 0, 0),
            postscript_bytes=255,
            decoded_bytes=1024,
            chunk_bytes=1024,
        )


def test_compressed_footer_rejects_corruption_and_expansion_limit():
    import zlib
    from pipewhy.formats._orc_tail import OrcTail, inspect_footer

    data = field(1, 3) + field(2, b"x" * 100)
    compressor = zlib.compressobj(wbits=-15)
    packed = compressor.compress(data) + compressor.flush()
    footer = (len(packed) * 2).to_bytes(3, "little") + packed
    stream = BytesIO(b"ORC" + footer + b"x\x01")
    tail = OrcTail(len(footer), 0, 1, 256)
    inspect_footer(
        stream, tail, postscript_bytes=255, decoded_bytes=1024, chunk_bytes=256
    )
    with pytest.raises(OrcTailError, match="compressed footer"):
        inspect_footer(
            stream, tail, postscript_bytes=255, decoded_bytes=16, chunk_bytes=256
        )
    with pytest.raises(OrcTailError, match="chunk limit"):
        inspect_footer(
            stream, tail, postscript_bytes=255, decoded_bytes=1024, chunk_bytes=128
        )
    bad = BytesIO(b"ORC" + footer[:-1] + b"\xff" + b"x\x01")
    with pytest.raises(OrcTailError):
        inspect_footer(
            bad, tail, postscript_bytes=255, decoded_bytes=1024, chunk_bytes=256
        )


def test_postscript_value_shapes_and_truncated_fields():
    candidates = [
        container(field(4, b"\x00\x0c"), b"\x0a\x06abc"),
        container(field(4, b"\x00\x0c"), b"\x09" + b"\x00" * 8),
        container(field(1, 1), field(4, 1), field(8000, b"ORC")),
        container(field(1, b"bad"), field(4, b"\x00\x0c"), field(8000, b"ORC")),
        container(field(1, 1), field(4, b"\x00\x0c\x00"), field(8000, b"ORC")),
        container(
            field(1, 1),
            field(4, b"\x00\x0c"),
            field(8000, b"ORC"),
            b"\x08" + b"\xff" * 9 + b"\x02",
        ),
    ]
    for data in candidates:
        with pytest.raises(OrcTailError):
            read(data)


def inspect_fake_footer(footer, *, compression=0, decoded_bytes=1024, block=256):
    from pipewhy.formats._orc_tail import OrcTail, inspect_footer

    source = BytesIO(b"ORC" + footer + b"x\x01")
    return inspect_footer(
        source,
        OrcTail(len(footer), 0, compression, block),
        postscript_bytes=255,
        decoded_bytes=decoded_bytes,
        chunk_bytes=256,
    )


@pytest.mark.parametrize(
    "footer",
    [b"\x00", b"\x0a\x03x", b"\x09", b"\x0b", b"\x18\x01", field(3, field(6, 1))],
)
def test_malformed_or_encrypted_footer_is_rejected(footer):
    with pytest.raises(OrcTailError):
        inspect_fake_footer(footer)


def test_original_chunks_and_footer_limits():
    footer = field(1, 3)
    inspect_fake_footer(
        (len(footer) * 2 + 1).to_bytes(3, "little") + footer, compression=1
    )
    with pytest.raises(OrcTailError, match="footer limit"):
        inspect_fake_footer(footer, decoded_bytes=1)
    with pytest.raises(OrcTailError, match="footer limit"):
        inspect_fake_footer(
            (len(footer) * 2 + 1).to_bytes(3, "little") + footer,
            compression=1,
            decoded_bytes=1,
        )
    with pytest.raises(OrcTailError, match="compression header"):
        inspect_fake_footer(b"\x01", compression=1)
    with pytest.raises(OrcTailError, match="compression chunk"):
        inspect_fake_footer(b"\x00\x00\x00", compression=1)
    with pytest.raises(OrcTailError, match="compression chunk"):
        inspect_fake_footer(b"\x08\x00\x00x", compression=1)


def test_fixed_width_footer_wire_types_are_safely_skipped():
    inspect_fake_footer(b"\x09" + b"\x00" * 8 + b"\x15" + b"\x00" * 4)


def test_selected_physical_type_requires_exact_string_or_long():
    from pipewhy.formats._orc_tail import OrcPhysicalTypeError, _validate_types
    from pipewhy.formats.orc_schema import OrcField, OrcSchema

    root = field(1, 12) + field(2, b"\x01\x02") + field(3, b"id") + field(3, b"label")
    long_type = field(1, 4)
    string_type = field(1, 7)
    schema = OrcSchema((OrcField(0, "id", "int64"), OrcField(1, "label", "text")))
    _validate_types([root, long_type, string_type], schema)
    for unsupported in (
        field(1, 16) + field(4, 10),
        field(1, 17) + field(4, 10),
        field(1, 8),
        field(1, 7) + field(7, b"attribute"),
    ):
        with pytest.raises(OrcPhysicalTypeError):
            _validate_types([root, long_type, unsupported], schema)


def test_type_table_rejects_ambiguous_or_malformed_root():
    from pipewhy.formats._orc_tail import _validate_types
    from pipewhy.formats.orc_schema import OrcField, OrcSchema

    schema = OrcSchema((OrcField(0, "id", "int64"),))
    roots = [
        b"",
        field(1, 12) + field(2, b"\x01\x01") + field(3, b"id") + field(3, b"other"),
        field(1, 12) + field(2, b"\x03") + field(3, b"id"),
        field(1, 12) + field(2, b"\x01") + field(3, b"\xff"),
        field(1, 12) + field(2, b"\x01"),
    ]
    with pytest.raises(OrcTailError):
        _validate_types([], schema)
    for root in roots:
        with pytest.raises(OrcTailError):
            _validate_types([root, field(1, 4)], schema)
