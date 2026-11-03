from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
from io import BytesIO

import pytest

from pipewhy.formats import (
    CsvField,
    CsvLimits,
    CsvReadError,
    CsvSchema,
    JsonlField,
    JsonlLimits,
    JsonlReadError,
    JsonlSchema,
    SourceError,
    iter_csv_batches,
    iter_jsonl_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record


def opener(data, handles):
    @contextmanager
    def verified(digest, limit):
        if len(data) > limit:
            raise SourceError("SOURCE_LIMIT", "Source exceeds byte limit")
        if sha256(data).hexdigest() != digest:
            raise SourceError("SOURCE_VERSION_MISMATCH", "Source version mismatch")
        with BytesIO(data) as stream:
            handles.append(stream)
            yield stream
            if sha256(data).hexdigest() != digest:
                raise SourceError("SOURCE_CHANGED", "Source changed")

    return verified


def words(batches):
    result = []
    for batch in batches:
        pool, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(pool[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


def read_format(format_name, source, digest):
    if format_name == "csv":
        return iter_csv_batches(
            source,
            sha256_hex=digest,
            schema=CsvSchema((CsvField(0, "x", "text"),)),
            limits=CsvLimits(1024, 256, 64, 8, 1, 512, 20),
        )
    return iter_jsonl_batches(
        source,
        sha256_hex=digest,
        schema=JsonlSchema((JsonlField(0, "x", "text"),)),
        limits=JsonlLimits(1024, 256, 64, 8, 1, 512, 20, 32, 100),
    )


@pytest.mark.parametrize("format_name", ["csv", "jsonl"])
def test_local_and_verified_memory_sources_match_independent_records(
    tmp_path, format_name
):
    payload = b"x\na\nb\n" if format_name == "csv" else b'{"x":"a"}\n{"x":"b"}\n'
    source_path = tmp_path / "input"
    source_path.write_bytes(payload)
    handles = []
    digest = sha256(payload).hexdigest()
    memory = words(
        read_format(format_name, opener(bytearray(payload), handles), digest)
    )
    local = words(read_format(format_name, source_path, digest))
    expected = [tuple(encode_record([(0, value)]).words) for value in ("a", "b")]
    assert memory == local == expected
    assert len(handles) == 1 and handles[0].closed


@pytest.mark.parametrize("format_name", ["csv", "jsonl"])
def test_verified_source_changes_and_cancellation_are_explicit(format_name):
    payload = bytearray(
        b"x\na\nb\n" if format_name == "csv" else b'{"x":"a"}\n{"x":"b"}\n'
    )
    handles = []
    error = CsvReadError if format_name == "csv" else JsonlReadError
    digest = sha256(payload).hexdigest()
    batches = read_format(format_name, opener(payload, handles), digest)
    next(batches)
    payload[payload.index(b"b")] = ord("c")
    with pytest.raises(error, match="SOURCE_CHANGED"):
        list(batches)
    assert handles[-1].closed
    fresh = read_format(
        format_name, opener(payload, handles), sha256(payload).hexdigest()
    )
    next(fresh)
    fresh.close()
    assert handles[-1].closed


def test_source_manager_cannot_swallow_parser_failure():
    @contextmanager
    def suppressing(digest, limit):
        with BytesIO(b"x\nnot-a-number\n") as stream:
            try:
                yield stream
            except CsvReadError:
                return

    payload = b"x\nnot-a-number\n"
    schema = CsvSchema((CsvField(0, "x", "int64"),))
    with pytest.raises(CsvReadError, match="CSV_INVALID_VALUE"):
        list(
            iter_csv_batches(
                suppressing,
                sha256_hex=sha256(payload).hexdigest(),
                schema=schema,
                limits=CsvLimits(1024, 256, 64, 8, 1, 512, 20),
            )
        )


def test_custom_source_enforces_digest_limit_and_sanitized_failure_category():
    payload = bytearray(b"x\na\n")
    handles = []
    reader = opener(payload, handles)
    schema = CsvSchema((CsvField(0, "x", "text"),))
    limits = CsvLimits(1024, 256, 64, 8, 1, 512, 20)
    with pytest.raises(CsvReadError, match="CSV_SOURCE_VERSION_MISMATCH"):
        list(
            iter_csv_batches(reader, sha256_hex="0" * 64, schema=schema, limits=limits)
        )
    with pytest.raises(CsvReadError, match="CSV_SOURCE_LIMIT"):
        list(
            iter_csv_batches(
                reader,
                sha256_hex=sha256(payload).hexdigest(),
                schema=schema,
                limits=replace(limits, source_bytes=2),
            )
        )
    with pytest.raises(ValueError, match="stable category"):
        SourceError("secret source value", "details")
    assert not handles
