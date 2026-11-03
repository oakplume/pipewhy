from hashlib import sha256

import pytest

from pipewhy.formats.csv_reader import iter_csv_batches
from pipewhy.formats.csv_schema import CsvField, CsvLimits, CsvSchema
from pipewhy.formats.tsv_reader import TsvReadError, iter_tsv_batches
from pipewhy.formats.tsv_schema import TsvSchema
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def bounds():
    return CsvLimits(4096, 1024, 256, 8, 2, 1024, 10)


def schema():
    return TsvSchema(
        (CsvField(1, "id", "int64"), CsvField(2, "text", "text", True, ("NULL",)))
    )


def read(tmp_path, data, **kwargs):
    path = tmp_path / "rows.tsv"
    path.write_bytes(data)
    return iter_tsv_batches(
        path,
        sha256_hex=sha256(data).hexdigest(),
        schema=kwargs.get("schema", schema()),
        limits=kwargs.get("limits", bounds()),
        profile=kwargs.get("profile", Profile.STRICT),
    )


def test_identity_and_round_trip_preserve_csv_identity():
    tsv = schema()
    csv = CsvSchema(tsv.fields)
    assert TsvSchema.from_descriptor(tsv.descriptor) == tsv
    assert tsv.identity != csv.identity
    assert csv.descriptor["format"] == "pipewhy.csv-schema"
    with pytest.raises(ValueError):
        TsvSchema.from_descriptor(csv.descriptor)
    with pytest.raises(ValueError):
        TsvSchema.from_descriptor({"format": "pipewhy.tsv-schema"})
    with pytest.raises(ValueError):
        TsvSchema.from_descriptor([])


@pytest.mark.parametrize("profile", list(Profile))
def test_tsv_quoting_multiline_and_nulls(tmp_path, profile):
    data = b'id\ttext\r\n1\t"two\tlines\r\nand ""quotes"""\r\n2\tNULL\r\n'
    batches = list(read(tmp_path, data, profile=profile))
    actual = [
        tuple(batch.words[start : start + length])
        for batch in batches
        for start, length in zip(batch.offsets, batch.lengths, strict=True)
    ]
    expected = [
        encode_record([(1, 1), (2, 'two\tlines\r\nand "quotes"')], profile=profile),
        encode_record([(1, 2), (2, None)], profile=profile),
    ]
    assert actual == [tuple(row.words) for row in expected]


@pytest.mark.parametrize(
    "data,reason",
    [
        (b"id\tid\n1\t2\n", "TSV_INVALID_HEADER"),
        (b"id\ttext\n1\n", "TSV_FIELD_COUNT"),
        (b"id\ttext\nX\tx\n", "TSV_INVALID_VALUE"),
        (b'id\ttext\n1\t"bad\n', "TSV_MALFORMED_INPUT"),
        (b"id\ttext\n1\t\xff\n", "TSV_MALFORMED_INPUT"),
    ],
)
def test_tsv_failures_are_explicit(tmp_path, data, reason):
    with pytest.raises(TsvReadError) as error:
        list(read(tmp_path, data))
    assert error.value.reason == reason


def test_tsv_reader_and_csv_reader_reject_the_other_schema(tmp_path):
    with pytest.raises(TypeError):
        list(read(tmp_path, b"", schema=CsvSchema(schema().fields)))
    with pytest.raises(TypeError):
        list(
            iter_csv_batches(
                tmp_path / "none", sha256_hex="0" * 64, schema=schema(), limits=bounds()
            )
        )


def test_tsv_accepts_verified_stream_and_rejects_mutation():
    from contextlib import contextmanager
    from io import BytesIO

    content = b"id\ttext\n1\talpha\n"

    @contextmanager
    def open_input(digest, byte_limit):
        from pipewhy.formats.source import SourceError

        if len(content) > byte_limit:
            raise SourceError("SOURCE_LIMIT", "Memory source exceeds limit")
        yield BytesIO(content)
        if sha256(content).hexdigest() != digest:
            raise SourceError("SOURCE_VERSION_MISMATCH", "Memory source changed")

    batches = list(
        iter_tsv_batches(
            open_input,
            sha256_hex=sha256(content).hexdigest(),
            schema=schema(),
            limits=bounds(),
        )
    )
    assert len(batches) == 1
    with pytest.raises(TsvReadError, match="TSV_SOURCE_VERSION_MISMATCH"):
        list(
            iter_tsv_batches(
                open_input, sha256_hex="0" * 64, schema=schema(), limits=bounds()
            )
        )


def test_tsv_record_and_field_limits_are_enforced(tmp_path):
    from dataclasses import replace

    data = b"id\ttext\n1\tlong\n"
    with pytest.raises(TsvReadError, match="TSV_RECORD_LIMIT"):
        list(read(tmp_path, data, limits=replace(bounds(), record_bytes=5)))
    with pytest.raises(TsvReadError, match="TSV_FIELD_LIMIT"):
        list(read(tmp_path, data, limits=replace(bounds(), field_bytes=3)))
