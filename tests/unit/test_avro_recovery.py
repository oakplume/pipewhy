from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import platform
import sys

import pytest

from pipewhy.adapters.avro import AvroAdapter
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import avro_reader
from tests.unit.test_avro_capture import configured

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)
pytestmark = pytest.mark.skipif(
    not SUPPORTED, reason="Qualified local worker platforms"
)


def capture(source, store, data):
    source.path.write_bytes(data)
    return load_capture(
        scan_source(source, store, sha256(data).hexdigest(), retain="value")
    )


def test_invalid_file_is_unavailable_and_valid_retry_recovers(tmp_path):
    source, store, _ = configured(tmp_path)
    valid = source.path.read_bytes()
    good = capture(source, store, valid)
    failed = capture(source, store, b"invalid")
    recovered = capture(source, store, valid)
    source.path.unlink()
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.retained(1) is None
    assert compare(good.observations, failed.observations).overall is Status.UNKNOWN
    assert compare(good.observations, recovered.observations).overall is Status.SAME


@pytest.mark.parametrize("failure", ["source-changed", "output-corrupt"])
def test_changed_source_or_corrupt_frames_publish_no_records(
    tmp_path, monkeypatch, failure
):
    source, store, version = configured(tmp_path)
    original = avro_reader._launch

    def interrupted(directory, options):
        original(directory, options)
        if failure == "source-changed":
            source.path.write_bytes(b"changed")
        else:
            (directory / "frames.bin").write_bytes(b"invalid")

    monkeypatch.setattr(avro_reader, "_launch", interrupted)
    snapshot = scan_source(source, store, version, retain="value")
    expected = (
        "AVRO_SOURCE_CHANGED"
        if failure == "source-changed"
        else "AVRO_WORKER_OUTPUT_INVALID"
    )
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:" + expected,)
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_worker_timeout_does_not_publish_partial_records(tmp_path):
    source, store, version = configured(tmp_path)
    source = replace(source, worker_limits=replace(source.worker_limits, timeout_ms=1))
    snapshot = scan_source(source, store, version, retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:AVRO_WORKER_TIMEOUT",)
    assert not snapshot.arrays["record_words"]


@pytest.mark.parametrize("failure", ["backend", "interrupt"])
def test_failed_or_interrupted_capture_closes_reader_and_publishes_nothing(
    tmp_path, monkeypatch, failure
):
    source, store, version = configured(tmp_path)
    original = AvroAdapter.read
    closed = []

    def tracked(self, artifact, source_version, **options):
        with closing(original(self, artifact, source_version, **options)) as batches:
            try:
                yield next(batches)
                if failure == "interrupt":
                    raise KeyboardInterrupt
                yield from batches
            finally:
                closed.append(True)

    monkeypatch.setattr(AvroAdapter, "read", tracked)
    if failure == "backend":

        def fail(batches, context):
            next(iter(batches))
            raise RuntimeError("backend failed")

        monkeypatch.setattr("pipewhy.cli.capture.cpu_backend.fingerprint_batches", fail)
    with pytest.raises(KeyboardInterrupt if failure == "interrupt" else RuntimeError):
        scan_source(
            source,
            store,
            version,
            retain="value",
            backend="cpu" if failure == "backend" else "reference",
        )
    assert closed == [True]
    assert not list(store.snapshots.iterdir())


def test_corrupted_sync_marker_is_unavailable_without_partial_records(tmp_path):
    source, store, _ = configured(tmp_path)
    content = source.path.read_bytes()
    corrupted = content[:-1] + bytes([content[-1] ^ 1])
    failed = capture(source, store, corrupted)
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.snapshot.metadata.failures == ("1:AVRO_SYNC_MISMATCH",)
    assert failed.retained(1) is None
    assert not failed.snapshot.arrays["record_words"]
