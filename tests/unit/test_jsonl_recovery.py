from contextlib import closing
from hashlib import sha256

import pytest

from pipewhy.adapters.jsonl import JsonlAdapter, JsonlSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import JsonlField, JsonlLimits, JsonlSchema
from pipewhy.snapshots import LocalSnapshotStore


def configured(tmp_path):
    path = tmp_path / "events.jsonl"
    schema = JsonlSchema((JsonlField(0, "id", "int64"),))
    source = JsonlSource(
        "events", path, schema, JsonlLimits(4096, 1024, 256, 8, 1, 1024, 100, 32, 100)
    )
    return source, LocalSnapshotStore(tmp_path / "store")


def capture(source, store, data):
    source.path.write_bytes(data)
    return load_capture(
        scan_source(source, store, sha256(data).hexdigest(), retain="value")
    )


@pytest.mark.parametrize(
    "bad",
    [
        b'{"id":1}\n{"id":true}\n',
        b'{"id":1}\n{"id":2,"id":3}\n',
        b'{"id":1}\n{"id":[]}\n',
    ],
)
def test_failed_observation_is_unknown_and_valid_retry_recovers(tmp_path, bad):
    source, store = configured(tmp_path)
    good = capture(source, store, b'{"id":1}\n')
    failed = capture(source, store, bad)
    recovered = capture(source, store, b'{"id":1}\n')
    source.path.unlink()
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.snapshot.metadata.expected_records is None
    assert failed.retained(1) is None
    assert compare(good.observations, failed.observations).overall is Status.UNKNOWN
    assert compare(good.observations, recovered.observations).overall is Status.SAME
    assert failed.index.graph.context.coverage == "UNKNOWN"


def test_backend_failure_closes_reader_without_publishing(tmp_path, monkeypatch):
    source, store = configured(tmp_path)
    payload = b'{"id":1}\n{"id":2}\n'
    source.path.write_bytes(payload)
    original = JsonlAdapter.read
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

    monkeypatch.setattr(JsonlAdapter, "read", tracked)
    monkeypatch.setattr("pipewhy.cli.capture.cpu_backend.fingerprint_batches", fail)
    with pytest.raises(RuntimeError, match="backend failed"):
        scan_source(
            source, store, sha256(payload).hexdigest(), backend="cpu", retain="value"
        )
    assert closed == [True]
    assert not list(store.snapshots.iterdir())
