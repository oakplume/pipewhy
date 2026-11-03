from dataclasses import replace
from io import BytesIO
import json
import zlib
from typing import cast

from avro.datafile import DataFileWriter
from avro.io import BinaryDecoder, DatumReader, DatumWriter
from avro.schema import parse
import pytest

from pipewhy.formats._avro_container import AvroContainerError, read_blocks
from pipewhy.formats.avro_schema import AvroField, AvroLimits, AvroSchema

WRITER = {
    "type": "record",
    "name": "Order",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "label", "type": ["null", "string"]},
    ],
}
ROWS = [{"id": -1, "label": "café"}, {"id": 2, "label": None}]


def schema(legacy=False):
    return AvroSchema(
        json.dumps(WRITER),
        (AvroField(1, "id", "long"), AvroField(2, "label", "string", True)),
        ("null", "deflate"),
        legacy,
    )


def limits():
    return AvroLimits(
        100000, 10000, 10, 10000, 10, 10, 10000, 10000, 100, 100, 1000, 10, 1000
    )


def make_file(tmp_path, codec="null"):
    path = tmp_path / "rows.avro"
    with path.open("wb") as stream:
        with DataFileWriter(
            stream, DatumWriter(), parse(json.dumps(WRITER)), codec=codec
        ) as writer:
            for row in ROWS:
                writer.append(row)
    return path.read_bytes()


def records(data, configured_schema=None, configured_limits=None):
    selected = configured_schema or schema()
    result = []
    for count, block in read_blocks(
        BytesIO(data), schema=selected, limits=configured_limits or limits()
    ):
        decoder = BinaryDecoder(block)
        reader = DatumReader(parse(selected.writer_schema))
        result.extend(reader.read(decoder) for _ in range(count))
        assert block.read() == b""
    return result


def test_null_container_and_opt_in_apache_deflate(tmp_path):
    assert records(make_file(tmp_path)) == ROWS
    compressed = make_file(tmp_path, "deflate")
    with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
        records(compressed)
    assert records(compressed, schema(True)) == ROWS


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"source_bytes": 8}, "AVRO_SOURCE_LIMIT"),
        ({"metadata_bytes": 8}, "AVRO_METADATA_LIMIT"),
        ({"metadata_entries": 1}, "AVRO_METADATA_LIMIT"),
        ({"schema_bytes": 4}, "AVRO_SCHEMA_LIMIT"),
        ({"schema_depth": 2}, "AVRO_SCHEMA_DEPTH_LIMIT"),
        ({"field_count": 1}, "AVRO_FIELD_COUNT_LIMIT"),
        ({"compressed_block_bytes": 1}, "AVRO_COMPRESSED_BLOCK_LIMIT"),
        ({"decompressed_block_bytes": 1}, "AVRO_DECOMPRESSED_BLOCK_LIMIT"),
        ({"block_records": 1}, "AVRO_RECORD_LIMIT"),
        ({"max_records": 1}, "AVRO_RECORD_LIMIT"),
    ],
)
def test_limits_fail_closed(tmp_path, change, reason):
    with pytest.raises(AvroContainerError, match=reason):
        records(make_file(tmp_path), configured_limits=replace(limits(), **change))


def test_corrupt_or_missing_sync_and_truncated_file_fail(tmp_path):
    content = make_file(tmp_path)
    for bad in (content[:-1], content[:-16], content[:-1] + bytes([content[-1] ^ 1])):
        with pytest.raises(AvroContainerError):
            records(bad)
    with pytest.raises(AvroContainerError, match="AVRO_INVALID_HEADER"):
        records(b"NOPE" + content[4:])


def test_schema_and_codec_mismatch_fail(tmp_path):
    content = make_file(tmp_path)
    different = AvroSchema(
        json.dumps({**WRITER, "name": "Other"}), schema().fields, schema().codecs
    )
    with pytest.raises(AvroContainerError, match="AVRO_SCHEMA_MISMATCH"):
        records(content, different)
    strict_codec = replace(
        schema(True), codecs=("null",), allow_apache_legacy_deflate=False
    )
    with pytest.raises(AvroContainerError, match="AVRO_CODEC_UNSUPPORTED"):
        records(make_file(tmp_path, "deflate"), strict_codec)


def test_deflate_limit_and_trailing_integrity(tmp_path):
    from pipewhy.formats._avro_container import _inflate

    compressor = zlib.compressobj(wbits=-15)
    encoded = compressor.compress(b"a" * 100) + compressor.flush()
    assert _inflate(encoded, schema(), 100) == b"a" * 100
    for bad in (encoded[:-1], encoded + b"x"):
        with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
            _inflate(bad, schema(True), 100)
    with pytest.raises(AvroContainerError, match="AVRO_DECOMPRESSED_BLOCK_LIMIT"):
        _inflate(encoded, schema(), 99)


def container_bytes(
    entries,
    *,
    negative_map=False,
    declared_metadata_size=None,
    count=2,
    block=None,
    sync=b"x" * 16,
):
    from avro.io import BinaryEncoder

    metadata = BytesIO()
    encoder = BinaryEncoder(metadata)
    for key, value in entries:
        encoder.write_utf8(key)
        encoder.write_bytes(value)
    output = BytesIO()
    output.write(b"Obj\x01")
    encoder = BinaryEncoder(output)
    encoder.write_long(-len(entries) if negative_map else len(entries))
    if negative_map:
        encoder.write_long(
            len(metadata.getvalue())
            if declared_metadata_size is None
            else declared_metadata_size
        )
    output.write(metadata.getvalue())
    encoder.write_long(0)
    output.write(sync)
    if block is None:
        datum = BytesIO()
        value_encoder = BinaryEncoder(datum)
        writer = DatumWriter(parse(json.dumps(WRITER)))
        for row in ROWS:
            writer.write(row, value_encoder)
        block = datum.getvalue()
    encoder.write_long(count)
    encoder.write_long(len(block))
    output.write(block)
    output.write(sync)
    return output.getvalue()


def test_negative_metadata_blocks_and_default_codec():
    entries = [("avro.schema", json.dumps(WRITER).encode())]
    assert records(container_bytes(entries, negative_map=True)) == ROWS
    with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
        records(container_bytes(entries, negative_map=True, declared_metadata_size=1))


def test_duplicate_missing_and_reserved_metadata_are_rejected():
    entry = ("avro.schema", json.dumps(WRITER).encode())
    for entries, reason in [
        ([entry, entry], "AVRO_METADATA_DUPLICATE"),
        ([("note", b"x")], "AVRO_SCHEMA_MISSING"),
        ([entry, ("avro.unsupported", b"x")], "AVRO_METADATA_UNSUPPORTED"),
    ]:
        with pytest.raises(AvroContainerError, match=reason):
            records(container_bytes(entries))


def test_schema_duplicate_keys_and_invalid_values_do_not_escape():
    for schema_bytes in (b'{"type":"record","type":"record"}', b"\xff"):
        with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
            records(container_bytes([("avro.schema", schema_bytes)]))


def test_zero_or_negative_block_count_fails():
    entry = ("avro.schema", json.dumps(WRITER).encode())
    for count in (0, -1):
        with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
            records(container_bytes([entry], count=count))


def test_type_and_missing_or_invalid_header_fail():
    with pytest.raises(TypeError, match="schema and limits"):
        list(read_blocks(BytesIO(), schema=schema(), limits=cast(AvroLimits, None)))
    with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
        records(b"Obj")


def test_malformed_metadata_lengths_and_budget_are_rejected():
    with pytest.raises(AvroContainerError, match="AVRO_METADATA_LIMIT"):
        records(
            b"Obj\x01\x80\x01", configured_limits=replace(limits(), metadata_bytes=5)
        )
    with pytest.raises(AvroContainerError, match="AVRO_INPUT_INVALID"):
        records(b"Obj\x01\x02\x01")
    entry = ("avro.schema", json.dumps(WRITER).encode())
    with pytest.raises(AvroContainerError, match="AVRO_METADATA_LIMIT"):
        records(container_bytes([entry], negative_map=True, declared_metadata_size=-1))


def test_metadata_varint_never_reads_past_the_configured_boundary():
    class TrackedStream(BytesIO):
        furthest = 0

        def read(self, size=-1):
            data = super().read(size)
            self.furthest = max(self.furthest, self.tell())
            return data

    stream = TrackedStream(b"Obj\x01\x80\x01")
    with pytest.raises(AvroContainerError, match="AVRO_METADATA_LIMIT"):
        list(
            read_blocks(
                stream, schema=schema(), limits=replace(limits(), metadata_bytes=5)
            )
        )
    assert stream.furthest <= 5


def test_large_bounded_schema_supports_remaining_bytes_check():
    from dataclasses import replace

    document = {**WRITER, "doc": "x" * (1024 * 1024 + 1)}
    selected = replace(schema(), writer_schema=json.dumps(document))
    content = container_bytes([("avro.schema", json.dumps(document).encode())])
    resource_limits = replace(
        limits(), source_bytes=3000000, metadata_bytes=2000000, schema_bytes=2000000
    )
    blocks = list(
        read_blocks(BytesIO(content), schema=selected, limits=resource_limits)
    )
    assert len(blocks) == 1 and blocks[0][0] == 2


def test_missing_optional_library_fails_explicitly(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def missing(name, *args, **kwargs):
        if name.startswith("avro."):
            raise ImportError("optional library unavailable")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(AvroContainerError, match="AVRO_CAPABILITY_UNAVAILABLE"):
        list(read_blocks(BytesIO(), schema=schema(), limits=limits()))
