from dataclasses import replace
from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import platform
import sys
from typing import cast

import pyarrow as pa
import pyarrow.orc as pq
import pytest

import pipewhy.formats._local_worker as local_worker

from pipewhy.formats import (
    OrcField,
    OrcLimits,
    OrcReadError,
    OrcSchema,
    OrcWorkerLimits,
    read_orc_batches,
)
from pipewhy.formats import orc_reader
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def source(tmp_path):
    output = BytesIO()
    table = pa.Table.from_pylist(
        [{"id": -1, "label": "café"}, {"id": 2, "label": None}],
        schema=pa.schema(
            [pa.field("id", pa.int64(), nullable=False), pa.field("label", pa.string())]
        ),
    )
    pq.write_table(table, output, compression="uncompressed")
    path = tmp_path / "rows.orc"
    path.write_bytes(output.getvalue())
    return path, sha256(output.getvalue()).hexdigest()


def schema():
    return OrcSchema((OrcField(1, "id", "int64"), OrcField(2, "label", "text", True)))


def limits():
    return OrcLimits(100000, 90000, 90000, 262144, 100, 10, 1000, 10, 255, 2, 1000, 100)


def worker_limits():
    memory = 512 * 1024 * 1024 if sys.platform == "win32" else 1024 * 1024 * 1024
    return OrcWorkerLimits(memory, 15000, 4000, 10000)


def records(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_local_reader_returns_only_verified_worker_results(tmp_path, profile):
    path, version = source(tmp_path)
    result = read_orc_batches(
        path,
        sha256_hex=version,
        schema=schema(),
        limits=limits(),
        worker_limits=worker_limits(),
        profile=profile,
    )
    expected = [
        tuple(encode_record([(1, identifier), (2, label)], profile=profile).words)
        for identifier, label in ((-1, "café"), (2, None))
    ]
    assert records(result) == expected
    assert all(batch.profile_id == profile.identity for batch in result)


def test_wrong_source_version_fails_before_worker_launch(tmp_path, monkeypatch):
    path, _ = source(tmp_path)

    def unexpected(*args):
        raise AssertionError("worker should not start")

    monkeypatch.setattr(orc_reader, "_launch", unexpected)
    with pytest.raises(OrcReadError, match="ORC_SOURCE_VERSION_MISMATCH"):
        read_orc_batches(
            path,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_missing_optional_dependency_is_explicit(tmp_path, monkeypatch):
    path, version = source(tmp_path)
    monkeypatch.setattr(orc_reader, "find_spec", lambda name: None)
    with pytest.raises(OrcReadError, match="ORC_CAPABILITY_UNAVAILABLE"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_output_corruption_and_source_change_fail_closed(tmp_path, monkeypatch):
    path, version = source(tmp_path)
    launch = orc_reader._launch

    def corrupt_output(directory, options):
        launch(directory, options)
        (directory / "frames.bin").write_bytes(b"invalid")

    monkeypatch.setattr(orc_reader, "_launch", corrupt_output)
    with pytest.raises(OrcReadError, match="ORC_WORKER_OUTPUT_INVALID"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )

    def change_source(directory, options):
        launch(directory, options)
        path.write_bytes(b"changed")

    monkeypatch.setattr(orc_reader, "_launch", change_source)
    with pytest.raises(OrcReadError, match="ORC_SOURCE_CHANGED"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_worker_timeout_and_output_limit_fail_without_results(tmp_path):
    path, version = source(tmp_path)
    with pytest.raises(OrcReadError, match="ORC_WORKER_TIMEOUT"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=replace(worker_limits(), timeout_ms=1),
        )
    with pytest.raises(OrcReadError, match="ORC_WORKER_OUTPUT_LIMIT"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=replace(worker_limits(), frame_bytes=65),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_decoder_reports_safe_specific_failure_categories(tmp_path):
    path, version = source(tmp_path)
    missing = OrcSchema((OrcField(1, "not-a-column", "int64"),))
    with pytest.raises(OrcReadError, match="ORC_MISSING_FIELD"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=missing,
            limits=limits(),
            worker_limits=worker_limits(),
        )
    path.write_bytes(b"invalid")
    with pytest.raises(OrcReadError, match="ORC_INVALID_METADATA"):
        read_orc_batches(
            path,
            sha256_hex=sha256(b"invalid").hexdigest(),
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("memory_bytes", True),
        ("memory_bytes", 0),
        ("memory_bytes", 2**63),
        ("timeout_ms", 0),
        ("timeout_ms", 2**32 - 1),
        ("frame_bytes", 1),
        ("output_bytes", 1),
    ],
)
def test_invalid_worker_limits_are_rejected(field, value):
    with pytest.raises(ValueError):
        replace(worker_limits(), **{field: value})


def test_reader_rejects_untyped_configuration(tmp_path):
    path, version = source(tmp_path)
    with pytest.raises(TypeError):
        read_orc_batches(
            cast(Path, str(path)),
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
    with pytest.raises(TypeError):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=cast(OrcSchema, None),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_environment_does_not_forward_unrelated_secrets(monkeypatch):
    monkeypatch.setenv("PIPEWHY_TEST_SECRET", "not-a-real-secret")
    assert "PIPEWHY_TEST_SECRET" not in local_worker.worker_environment()


def test_worker_failure_file_accepts_only_bounded_known_codes(tmp_path):
    assert orc_reader._worker_failure(tmp_path) is None
    path = tmp_path / "failure.code"
    for data in (b"x" * 65, b"\xff", b"ORC_SECRET_VALUE"):
        path.write_bytes(data)
        assert orc_reader._worker_failure(tmp_path) is None
    path.write_bytes(b"ORC_SCHEMA_MISMATCH")
    assert orc_reader._worker_failure(tmp_path) == "ORC_SCHEMA_MISMATCH"
    path.unlink()
    path.mkdir()
    assert orc_reader._worker_failure(tmp_path) is None


def test_platform_dispatch_and_environment_are_explicit(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(platform, "machine", lambda: "x86_64")
    seen = {}
    monkeypatch.setattr(
        local_worker, "run_linux_worker", lambda **kwargs: seen.update(kwargs)
    )
    monkeypatch.setenv("PIPEWHY_TEST_SECRET", "not-a-real-secret")
    orc_reader._launch(tmp_path, worker_limits())
    assert seen["directory"] == tmp_path
    assert "PIPEWHY_TEST_SECRET" not in seen["environment"]
    monkeypatch.setattr(platform, "machine", lambda: "unsupported")
    with pytest.raises(WorkerLimitError, match="WORKER_PLATFORM_UNSUPPORTED"):
        orc_reader._launch(tmp_path, worker_limits())


def test_missing_source_and_invalid_worker_output_are_sanitized(tmp_path, monkeypatch):
    missing = tmp_path / "missing.orc"
    with pytest.raises(OrcReadError, match="ORC_IO_FAILED"):
        read_orc_batches(
            missing,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
    path, version = source(tmp_path)

    def directory_instead_of_output(directory, options):
        (directory / "frames.bin").mkdir()

    monkeypatch.setattr(orc_reader, "_launch", directory_instead_of_output)
    with pytest.raises(OrcReadError, match="ORC_WORKER_OUTPUT_INVALID"):
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


def test_untrusted_failure_code_cannot_escape_to_user(tmp_path, monkeypatch):
    path, version = source(tmp_path)

    def failed_worker(directory, options):
        (directory / "failure.code").write_text("ORC_SECRET_VALUE", encoding="ascii")
        raise WorkerLimitError("WORKER_FAILED")

    monkeypatch.setattr(orc_reader, "_launch", failed_worker)
    with pytest.raises(OrcReadError, match="ORC_WORKER_FAILED") as error:
        read_orc_batches(
            path,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )
    assert "SECRET" not in str(error.value)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_verified_memory_source_matches_local_source(tmp_path):
    path, version = source(tmp_path)
    content = path.read_bytes()

    @contextmanager
    def open_memory(digest, byte_limit):
        assert sha256(content).hexdigest() == digest and len(content) <= byte_limit
        with BytesIO(content) as stream:
            yield stream
        assert sha256(content).hexdigest() == digest

    local = read_orc_batches(
        path,
        sha256_hex=version,
        schema=schema(),
        limits=limits(),
        worker_limits=worker_limits(),
    )
    memory = read_orc_batches(
        open_memory,
        sha256_hex=version,
        schema=schema(),
        limits=limits(),
        worker_limits=worker_limits(),
    )
    assert records(memory) == records(local)


@pytest.mark.parametrize("failure", ["version", "limit"])
def test_staging_checks_provider_bytes_before_worker_start(
    tmp_path, monkeypatch, failure
):
    path, version = source(tmp_path)
    content = path.read_bytes()

    @contextmanager
    def incorrect_source(digest, byte_limit):
        with BytesIO(content + b"changed") as stream:
            yield stream

    def unexpected(*args):
        raise AssertionError("worker should not start")

    monkeypatch.setattr(orc_reader, "_launch", unexpected)
    configured_limits = (
        replace(limits(), source_bytes=16) if failure == "limit" else limits()
    )
    expected = (
        "ORC_SOURCE_LIMIT" if failure == "limit" else "ORC_SOURCE_VERSION_MISMATCH"
    )
    with pytest.raises(OrcReadError, match=expected):
        read_orc_batches(
            incorrect_source,
            sha256_hex=version,
            schema=schema(),
            limits=configured_limits,
            worker_limits=worker_limits(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_provider_postcheck_failure_discards_complete_worker_output(tmp_path):
    from pipewhy.formats.source import SourceError

    path, version = source(tmp_path)
    content = path.read_bytes()

    @contextmanager
    def changed_source(digest, byte_limit):
        with BytesIO(content) as stream:
            yield stream
        raise SourceError("SOURCE_CHANGED", "Source changed during the read")

    with pytest.raises(OrcReadError, match="ORC_SOURCE_CHANGED"):
        read_orc_batches(
            changed_source,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker_limits(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_worker_rejects_varchar_that_arrow_exposes_as_string():
    path = (
        Path(__file__).parents[1]
        / "fixtures"
        / "orc-apache"
        / "orc_index_int_string.orc"
    )
    source_schema = OrcSchema((OrcField(1, "_col1", "text"),))
    with pytest.raises(OrcReadError, match="ORC_SCHEMA_MISMATCH"):
        read_orc_batches(
            path,
            sha256_hex=sha256(path.read_bytes()).hexdigest(),
            schema=source_schema,
            limits=limits(),
            worker_limits=worker_limits(),
        )
