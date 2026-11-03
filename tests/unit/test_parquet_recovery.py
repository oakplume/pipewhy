from contextlib import closing
from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import platform
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.adapters.parquet import ParquetAdapter, ParquetSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import (
    ParquetField,
    ParquetLimits,
    ParquetSchema,
    ParquetWorkerLimits,
)
from pipewhy.formats import parquet_reader
from pipewhy.snapshots import LocalSnapshotStore

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)
pytestmark = pytest.mark.skipif(
    not SUPPORTED, reason="Qualified local worker platforms"
)


def configured(tmp_path):
    memory = 512 * 1024 * 1024 if sys.platform == "win32" else 1024 * 1024 * 1024
    source = ParquetSource(
        "orders",
        tmp_path / "orders.parquet",
        ParquetSchema((ParquetField(0, "id", "int64", True),)),
        ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 1, 1000, 100),
        ParquetWorkerLimits(memory, 15000, 4000, 10000),
    )
    return source, LocalSnapshotStore(tmp_path / "store")


def content(values):
    output = BytesIO()
    pq.write_table(
        pa.table({"id": values}, schema=pa.schema([pa.field("id", pa.int64())])),
        output,
        row_group_size=1,
    )
    return output.getvalue()


def capture(source, store, data):
    source.path.write_bytes(data)
    return load_capture(
        scan_source(source, store, sha256(data).hexdigest(), retain="value")
    )


def test_invalid_file_is_unknown_and_valid_retry_recovers(tmp_path):
    source, store = configured(tmp_path)
    valid = content([1, 2])
    good = capture(source, store, valid)
    failed = capture(source, store, b"invalid")
    recovered = capture(source, store, valid)
    source.path.unlink()
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.snapshot.metadata.expected_records is None
    assert failed.retained(1) is None
    assert compare(good.observations, failed.observations).overall is Status.UNKNOWN
    assert compare(good.observations, recovered.observations).overall is Status.SAME
    assert failed.index.graph.context.coverage == "UNKNOWN"


@pytest.mark.parametrize("failure", ["source-changed", "output-corrupt"])
def test_source_change_or_corrupt_worker_output_never_publishes_records(
    tmp_path, monkeypatch, failure
):
    source, store = configured(tmp_path)
    valid = content([1, 2])
    source.path.write_bytes(valid)
    original = parquet_reader._launch

    def interrupted(directory, options):
        original(directory, options)
        if failure == "source-changed":
            source.path.write_bytes(b"changed")
        else:
            (directory / "frames.bin").write_bytes(b"invalid")

    monkeypatch.setattr(parquet_reader, "_launch", interrupted)
    snapshot = scan_source(source, store, sha256(valid).hexdigest(), retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    expected = (
        "PARQUET_SOURCE_CHANGED"
        if failure == "source-changed"
        else "PARQUET_WORKER_OUTPUT_INVALID"
    )
    assert snapshot.metadata.failures == ("1:" + expected,)
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_backend_failure_closes_reader_without_publishing(tmp_path, monkeypatch):
    source, store = configured(tmp_path)
    valid = content([1, 2])
    source.path.write_bytes(valid)
    original = ParquetAdapter.read
    closed = []

    def tracked(self, artifact, version, **options):
        with closing(original(self, artifact, version, **options)) as batches:
            try:
                yield from batches
            finally:
                closed.append(True)

    def fail(batches, context):
        next(iter(batches))
        raise RuntimeError("backend failed")

    monkeypatch.setattr(ParquetAdapter, "read", tracked)
    monkeypatch.setattr("pipewhy.cli.capture.cpu_backend.fingerprint_batches", fail)
    with pytest.raises(RuntimeError, match="backend failed"):
        scan_source(
            source, store, sha256(valid).hexdigest(), backend="cpu", retain="value"
        )
    assert closed == [True]
    assert not list(store.snapshots.iterdir())


def test_worker_timeout_is_unavailable_without_partial_records(tmp_path):
    source, store = configured(tmp_path)
    valid = content([1, 2])
    source.path.write_bytes(valid)
    source = replace(source, worker_limits=replace(source.worker_limits, timeout_ms=1))
    snapshot = scan_source(source, store, sha256(valid).hexdigest(), retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:PARQUET_WORKER_TIMEOUT",)
    assert not snapshot.arrays["record_words"]


def test_interrupted_capture_closes_reader_and_publishes_nothing(tmp_path, monkeypatch):
    source, store = configured(tmp_path)
    valid = content([1, 2])
    source.path.write_bytes(valid)
    original = ParquetAdapter.read
    closed = []

    def interrupted(self, artifact, version, **options):
        with closing(original(self, artifact, version, **options)) as batches:
            try:
                yield next(batches)
                raise KeyboardInterrupt
            finally:
                closed.append(True)

    monkeypatch.setattr(ParquetAdapter, "read", interrupted)
    with pytest.raises(KeyboardInterrupt):
        scan_source(source, store, sha256(valid).hexdigest(), retain="value")
    assert closed == [True]
    assert not list(store.snapshots.iterdir())
