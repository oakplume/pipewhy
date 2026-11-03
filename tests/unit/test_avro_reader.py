from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import platform
import sys
from typing import cast

import pytest

import pipewhy.formats.avro_reader as avro_reader
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats.avro_reader import (
    AvroReadError,
    AvroWorkerLimits,
    read_avro_batches,
)
from pipewhy.formats.avro_schema import AvroLimits
from pipewhy.formats.source import SourceError
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.unit.test_avro_container import ROWS, limits, make_file, schema

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def worker_limits():
    return AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000)


def unpack(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + size])
            for offset, size in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("codec", ["null", "deflate"])
def test_verified_local_file_and_memory_source_match_expected(tmp_path, profile, codec):
    content = make_file(tmp_path, codec)
    path = tmp_path / "rows.avro"
    version = sha256(content).hexdigest()
    selected = schema(codec == "deflate")

    @contextmanager
    def memory(digest, byte_limit):
        assert digest == version and len(content) <= byte_limit
        with BytesIO(content) as stream:
            yield stream
        assert sha256(content).hexdigest() == digest

    expected = [
        tuple(encode_record([(1, row["id"]), (2, row["label"])], profile=profile).words)
        for row in ROWS
    ]
    for source in (path, memory):
        batches = read_avro_batches(
            source,
            sha256_hex=version,
            schema=selected,
            limits=limits(),
            worker_limits=worker_limits(),
            profile=profile,
        )
        assert unpack(batches) == expected


def test_invalid_input_and_missing_optional_dependency_fail(tmp_path, monkeypatch):
    with pytest.raises(TypeError):
        read_avro_batches(
            cast(Path, "bad"),
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
    monkeypatch.setattr(avro_reader, "find_spec", lambda name: None)
    with pytest.raises(AvroReadError, match="AVRO_CAPABILITY_UNAVAILABLE"):
        read_avro_batches(
            tmp_path / "missing",
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_source_digest_and_limit_checked_before_launch(tmp_path, monkeypatch):
    content = make_file(tmp_path)
    path = tmp_path / "rows.avro"

    def no_launch(*args):
        raise AssertionError("worker should not start")

    monkeypatch.setattr(avro_reader, "_launch", no_launch)
    with pytest.raises(AvroReadError, match="AVRO_SOURCE_VERSION_MISMATCH"):
        read_avro_batches(
            path,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )

    @contextmanager
    def oversized(digest, byte_limit):
        with BytesIO(content) as stream:
            yield stream

    small = AvroLimits(
        16, *[getattr(limits(), key) for key in list(limits().__dataclass_fields__)[1:]]
    )
    with pytest.raises(AvroReadError, match="AVRO_SOURCE_LIMIT"):
        read_avro_batches(
            oversized,
            sha256_hex=sha256(content).hexdigest(),
            schema=schema(),
            limits=small,
            worker_limits=worker_limits(),
        )


def test_failed_workers_and_invalid_output_are_sanitized(tmp_path, monkeypatch):
    content = make_file(tmp_path)
    path = tmp_path / "rows.avro"
    version = sha256(content).hexdigest()

    def fail(directory, options):
        (directory / "failure.code").write_text("SECRET_VALUE")
        raise WorkerLimitError("WORKER_FAILED")

    monkeypatch.setattr(avro_reader, "_launch", fail)
    with pytest.raises(AvroReadError, match="AVRO_WORKER_FAILED"):
        read_avro_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )

    def invalid(directory, options):
        (directory / "frames.bin").write_bytes(b"bad")

    monkeypatch.setattr(avro_reader, "_launch", invalid)
    with pytest.raises(AvroReadError, match="AVRO_WORKER_OUTPUT_INVALID"):
        read_avro_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_provider_final_verification_discards_worker_result(tmp_path):
    content = make_file(tmp_path)
    version = sha256(content).hexdigest()

    @contextmanager
    def changed(digest, byte_limit):
        with BytesIO(content) as stream:
            yield stream
        raise SourceError("SOURCE_CHANGED", "changed")

    with pytest.raises(AvroReadError, match="AVRO_SOURCE_CHANGED"):
        read_avro_batches(
            changed,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_missing_source_and_non_file_output_are_rejected(tmp_path, monkeypatch):
    with pytest.raises(AvroReadError, match="AVRO_IO_FAILED"):
        read_avro_batches(
            tmp_path / "missing",
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
    content = make_file(tmp_path)
    path = tmp_path / "rows.avro"

    def invalid(directory, options):
        (directory / "frames.bin").mkdir()

    monkeypatch.setattr(avro_reader, "_launch", invalid)
    with pytest.raises(AvroReadError, match="AVRO_WORKER_OUTPUT_INVALID"):
        read_avro_batches(
            path,
            sha256_hex=sha256(content).hexdigest(),
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_worker_timeout_and_known_failure_codes_are_reported(tmp_path, monkeypatch):
    content = make_file(tmp_path)
    path = tmp_path / "rows.avro"
    version = sha256(content).hexdigest()

    def timeout(directory, options):
        raise WorkerLimitError("WORKER_TIMEOUT")

    monkeypatch.setattr(avro_reader, "_launch", timeout)
    with pytest.raises(AvroReadError, match="AVRO_WORKER_TIMEOUT"):
        read_avro_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )

    def failed(directory, options):
        (directory / "failure.code").write_text("AVRO_FIELD_LIMIT")
        raise WorkerLimitError("WORKER_FAILED")

    monkeypatch.setattr(avro_reader, "_launch", failed)
    with pytest.raises(AvroReadError, match="AVRO_FIELD_LIMIT"):
        read_avro_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
