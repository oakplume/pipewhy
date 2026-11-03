from dataclasses import replace
from io import BytesIO
from typing import cast
import builtins

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.formats._parquet_decode import ParquetDecodeError, decode_in_worker
from pipewhy.formats.parquet_schema import ParquetField, ParquetLimits, ParquetSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def limits():
    return ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 2, 1000, 100)


def sample(table=None):
    if table is None:
        table = pa.Table.from_pylist(
            [
                {"amount": -1, "name": "café"},
                {"amount": 2, "name": None},
                {"amount": 3, "name": "e\u0301"},
            ],
            schema=pa.schema(
                [
                    pa.field("amount", pa.int64(), nullable=False),
                    pa.field("name", pa.string()),
                ]
            ),
        )
    output = BytesIO()
    pq.write_table(table, output, row_group_size=2, compression="zstd")
    return BytesIO(output.getvalue())


def schema():
    return ParquetSchema(
        (ParquetField(1, "amount", "int64"), ParquetField(2, "name", "text", True))
    )


def records(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_worker_decoder_maps_typed_rows_across_row_groups(profile):
    actual = records(
        decode_in_worker(sample(), schema=schema(), limits=limits(), profile=profile)
    )
    expected = [
        tuple(encode_record([(1, amount), (2, name)], profile=profile).words)
        for amount, name in ((-1, "café"), (2, None), (3, "e\u0301"))
    ]
    assert actual == expected


def test_projection_and_reordering_preserve_field_identity():
    selected = ParquetSchema((ParquetField(2, "name", "text", True),))
    actual = records(decode_in_worker(sample(), schema=selected, limits=limits()))
    assert actual == [
        tuple(encode_record([(2, name)]).words) for name in ("café", None, "e\u0301")
    ]
    reversed_schema = ParquetSchema(tuple(reversed(schema().fields)))
    assert records(
        decode_in_worker(sample(), schema=reversed_schema, limits=limits())
    ) == records(decode_in_worker(sample(), schema=schema(), limits=limits()))


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"source_bytes": 12}, "PARQUET_SOURCE_LIMIT"),
        ({"footer_bytes": 1}, "PARQUET_FOOTER_LIMIT"),
        ({"row_groups": 1}, "PARQUET_ROW_GROUP_LIMIT"),
        ({"max_records": 2}, "PARQUET_RECORD_COUNT_LIMIT"),
        ({"field_bytes": 2}, "PARQUET_FIELD_LIMIT"),
        ({"batch_words": 1}, "PARQUET_RECORD_WORD_LIMIT"),
    ],
)
def test_declared_limits_fail_closed(change, reason):
    with pytest.raises(ParquetDecodeError) as failure:
        list(
            decode_in_worker(
                sample(), schema=schema(), limits=replace(limits(), **change)
            )
        )
    assert failure.value.reason == reason


@pytest.mark.parametrize(
    "content,reason",
    [
        (b"", "PARQUET_INVALID_FOOTER"),
        (b"NOPE" + b"\x00" * 4 + b"PAR1", "PARQUET_INVALID_HEADER"),
        (b"PAR1" + b"\x00" * 4 + b"NOPE", "PARQUET_INVALID_FOOTER"),
        (b"PAR1" + b"\xff\xff\xff\x7f" + b"PAR1", "PARQUET_FOOTER_LIMIT"),
        (b"PAR1" + b"\x01\x00\x00\x00" + b"PAR1", "PARQUET_INVALID_FOOTER"),
    ],
)
def test_invalid_container_headers_and_footers_are_rejected(content, reason):
    with pytest.raises(ParquetDecodeError) as failure:
        list(decode_in_worker(BytesIO(content), schema=schema(), limits=limits()))
    assert failure.value.reason == reason


@pytest.mark.parametrize(
    "field,reason",
    [
        (ParquetField(1, "missing", "int64"), "PARQUET_MISSING_FIELD"),
        (ParquetField(1, "amount", "text"), "PARQUET_SCHEMA_MISMATCH"),
        (ParquetField(1, "amount", "int64", True), "PARQUET_SCHEMA_MISMATCH"),
    ],
)
def test_explicit_schema_mismatch_is_rejected(field, reason):
    with pytest.raises(ParquetDecodeError) as failure:
        list(
            decode_in_worker(sample(), schema=ParquetSchema((field,)), limits=limits())
        )
    assert failure.value.reason == reason


def test_nested_schema_is_rejected():
    table = pa.table({"amount": [[1]], "name": ["one"]})
    with pytest.raises(ParquetDecodeError) as failure:
        list(decode_in_worker(sample(table), schema=schema(), limits=limits()))
    assert failure.value.reason == "PARQUET_NESTED_UNSUPPORTED"


def test_schema_arguments_must_be_explicit_and_within_field_limit():
    with pytest.raises(TypeError):
        list(
            decode_in_worker(
                sample(), schema=cast(ParquetSchema, None), limits=limits()
            )
        )
    with pytest.raises(TypeError):
        list(
            decode_in_worker(
                sample(), schema=schema(), limits=cast(ParquetLimits, None)
            )
        )
    with pytest.raises(ValueError, match="field-count limit"):
        list(
            decode_in_worker(
                sample(), schema=schema(), limits=replace(limits(), field_count=1)
            )
        )


def test_file_field_count_and_duplicate_names_are_rejected():
    with pytest.raises(ParquetDecodeError, match="PARQUET_INVALID_SCHEMA"):
        list(
            decode_in_worker(
                sample(),
                schema=ParquetSchema((schema().fields[0],)),
                limits=replace(limits(), field_count=1),
            )
        )
    duplicate = pa.Table.from_arrays(
        [pa.array([1], type=pa.int64()), pa.array([2], type=pa.int64())],
        names=["amount", "amount"],
    )
    with pytest.raises(ParquetDecodeError, match="PARQUET_INVALID_SCHEMA"):
        list(
            decode_in_worker(
                sample(duplicate),
                schema=ParquetSchema((schema().fields[0],)),
                limits=limits(),
            )
        )


def test_corrupt_thrift_footer_is_sanitized():
    data = BytesIO(b"PAR1junk\x04\x00\x00\x00PAR1")
    with pytest.raises(ParquetDecodeError, match="PARQUET_INPUT_INVALID"):
        list(decode_in_worker(data, schema=schema(), limits=limits()))


def test_empty_file_has_no_records_and_word_limit_splits_batches():
    empty = pa.Table.from_pylist(
        [],
        schema=pa.schema(
            [
                pa.field("amount", pa.int64(), nullable=False),
                pa.field("name", pa.string()),
            ]
        ),
    )
    assert list(decode_in_worker(sample(empty), schema=schema(), limits=limits())) == []
    batches = list(
        decode_in_worker(
            sample(),
            schema=schema(),
            limits=replace(limits(), batch_records=10, batch_words=20),
        )
    )
    assert len(batches) == 3
    assert len(records(batches)) == 3


def test_rejects_a_decoder_batch_with_an_unexpected_projection(monkeypatch):
    source = sample()
    real_factory = pq.ParquetFile

    class WrongProjection:
        def __init__(self, *args, **kwargs):
            self.file = real_factory(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.file, name)

        def iter_batches(self, *args, **kwargs):
            for batch in self.file.iter_batches(*args, **kwargs):
                yield pa.RecordBatch.from_arrays(batch.columns, ["unexpected", "name"])

    monkeypatch.setattr(pq, "ParquetFile", WrongProjection)
    with pytest.raises(ParquetDecodeError, match="PARQUET_SCHEMA_MISMATCH"):
        list(decode_in_worker(source, schema=schema(), limits=limits()))


def test_optional_decoder_unavailable_is_explicit(monkeypatch):
    real_import = builtins.__import__

    def without_arrow(name, *args, **kwargs):
        if name == "pyarrow":
            raise ImportError("missing Arrow")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_arrow)
    with pytest.raises(ParquetDecodeError, match="PARQUET_CAPABILITY_UNAVAILABLE"):
        list(decode_in_worker(sample(), schema=schema(), limits=limits()))


def test_arrow_decoder_failure_is_sanitized(monkeypatch):
    source = sample()
    real_factory = pq.ParquetFile

    class CorruptRead:
        def __init__(self, *args, **kwargs):
            self.file = real_factory(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.file, name)

        def iter_batches(self, *args, **kwargs):
            raise pa.ArrowInvalid("sensitive source value")

    monkeypatch.setattr(pq, "ParquetFile", CorruptRead)
    with pytest.raises(ParquetDecodeError) as failure:
        list(decode_in_worker(source, schema=schema(), limits=limits()))
    assert failure.value.reason == "PARQUET_INPUT_INVALID"
    assert "sensitive" not in str(failure.value)
    assert failure.value.__suppress_context__


def test_row_limit_is_enforced_even_if_metadata_underreports(monkeypatch):
    source = sample()
    real_factory = pq.ParquetFile

    class UnderreportedFile:
        def __init__(self, *args, **kwargs):
            self.file = real_factory(*args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.file, name)

        @property
        def metadata(self):
            class Metadata:
                num_rows = 2
                num_row_groups = 2

            return Metadata()

    monkeypatch.setattr(pq, "ParquetFile", UnderreportedFile)
    with pytest.raises(ParquetDecodeError) as failure:
        list(
            decode_in_worker(
                source, schema=schema(), limits=replace(limits(), max_records=2)
            )
        )
    assert failure.value.reason == "PARQUET_RECORD_COUNT_LIMIT"
    assert failure.value.records_seen == 2
