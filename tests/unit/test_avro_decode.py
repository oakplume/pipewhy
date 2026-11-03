from dataclasses import replace
from io import BytesIO
from typing import cast

from avro.io import BinaryEncoder, DatumWriter
from avro.schema import parse
import pytest

from pipewhy.formats._avro_decode import AvroDecodeError, decode_in_worker
from pipewhy.formats.avro_schema import AvroLimits
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.unit.test_avro_container import (
    ROWS,
    WRITER,
    container_bytes,
    limits,
    make_file,
    schema,
)
import json


def unpack(batches):
    records = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        records.extend(
            tuple(words[offset : offset + size])
            for offset, size in zip(offsets, lengths, strict=True)
        )
    return records


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("codec", ["null", "deflate"])
def test_decoded_records_match_expected_values_and_profile(tmp_path, profile, codec):
    content = make_file(tmp_path, codec)
    actual = list(
        decode_in_worker(
            BytesIO(content),
            schema=schema(codec == "deflate"),
            limits=replace(limits(), batch_records=1),
            profile=profile,
        )
    )
    expected = [
        tuple(encode_record([(1, row["id"]), (2, row["label"])], profile=profile).words)
        for row in ROWS
    ]
    assert unpack(actual) == expected
    assert len(actual) == 2 and all(
        batch.profile_id == profile.identity for batch in actual
    )


def test_field_and_record_word_limits_are_enforced(tmp_path):
    content = make_file(tmp_path)
    with pytest.raises(AvroDecodeError, match="AVRO_FIELD_LIMIT") as error:
        list(
            decode_in_worker(
                BytesIO(content),
                schema=schema(),
                limits=replace(limits(), field_bytes=1),
            )
        )
    assert error.value.records_seen == 0
    with pytest.raises(AvroDecodeError, match="AVRO_RECORD_WORD_LIMIT"):
        list(
            decode_in_worker(
                BytesIO(content),
                schema=schema(),
                limits=replace(limits(), batch_words=1),
            )
        )


def test_extra_decoded_data_and_invalid_union_are_not_complete():
    entry = ("avro.schema", json.dumps(WRITER).encode())
    payload = BytesIO()
    encoder = BinaryEncoder(payload)
    writer = DatumWriter(parse(json.dumps(WRITER)))
    for row in ROWS:
        writer.write(row, encoder)
    with pytest.raises(AvroDecodeError, match="AVRO_BLOCK_TRAILING_DATA"):
        list(
            decode_in_worker(
                BytesIO(container_bytes([entry], block=payload.getvalue() + b"x")),
                schema=schema(),
                limits=limits(),
            )
        )
    bad = BytesIO()
    encoder = BinaryEncoder(bad)
    encoder.write_long(1)
    encoder.write_long(2)
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(
            decode_in_worker(
                BytesIO(container_bytes([entry], count=1, block=bad.getvalue())),
                schema=schema(),
                limits=limits(),
            )
        )


def test_container_failure_is_sanitized_and_decoder_arguments_are_checked():
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(decode_in_worker(BytesIO(b"bad"), schema=schema(), limits=limits()))
    with pytest.raises(TypeError, match="schema and limits"):
        list(
            decode_in_worker(BytesIO(), schema=schema(), limits=cast(AvroLimits, None))
        )


def test_negative_text_length_and_unexpected_decoder_value_fail(monkeypatch):
    import avro.io as avro_io

    entry = ("avro.schema", json.dumps(WRITER).encode())
    bad = BytesIO()
    encoder = BinaryEncoder(bad)
    encoder.write_long(1)
    encoder.write_long(1)
    encoder.write_long(-1)
    content = container_bytes([entry], count=1, block=bad.getvalue())
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(decode_in_worker(BytesIO(content), schema=schema(), limits=limits()))

    class InvalidDatumReader:
        def __init__(self, unused_schema):
            pass

        def read(self, decoder):
            return None

    monkeypatch.setattr(avro_io, "DatumReader", InvalidDatumReader)
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(decode_in_worker(BytesIO(content), schema=schema(), limits=limits()))


def test_empty_file_records_return_no_batches():
    entry = ("avro.schema", json.dumps(WRITER).encode())
    content = container_bytes([entry])
    header_end = content.index(b"x" * 16) + 16
    assert (
        list(
            decode_in_worker(
                BytesIO(content[:header_end]), schema=schema(), limits=limits()
            )
        )
        == []
    )


def test_decoder_missing_selected_fields_is_sanitized(monkeypatch):
    import avro.io as avro_io

    entry = ("avro.schema", json.dumps(WRITER).encode())

    class MissingFieldReader:
        def __init__(self, unused_schema):
            pass

        def read(self, decoder):
            return {}

    monkeypatch.setattr(avro_io, "DatumReader", MissingFieldReader)
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(
            decode_in_worker(
                BytesIO(container_bytes([entry])), schema=schema(), limits=limits()
            )
        )


def test_out_of_range_writer_long_is_rejected():
    entry = ("avro.schema", json.dumps(WRITER).encode())
    unsigned = 2**64
    encoded = bytearray()
    while unsigned >= 128:
        encoded.append((unsigned & 127) | 128)
        unsigned >>= 7
    encoded.append(unsigned)
    encoded.append(0)
    with pytest.raises(AvroDecodeError, match="AVRO_INPUT_INVALID"):
        list(
            decode_in_worker(
                BytesIO(container_bytes([entry], count=1, block=bytes(encoded))),
                schema=schema(),
                limits=limits(),
            )
        )


def test_missing_optional_library_is_explicit(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def missing(name, *args, **kwargs):
        if name.startswith("avro."):
            raise ImportError("optional library unavailable")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(AvroDecodeError, match="AVRO_CAPABILITY_UNAVAILABLE"):
        list(decode_in_worker(BytesIO(), schema=schema(), limits=limits()))
