from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.adapters.csv import CsvAdapter, CsvSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import CsvField, CsvLimits, CsvSchema
from pipewhy.snapshots import LocalSnapshotStore


def setup_source(tmp_path):
    payload = b"key,value\na,1\nb,2\n"
    path = tmp_path / "source.csv"
    path.write_bytes(payload)
    schema = CsvSchema((CsvField(0, "key", "text"), CsvField(1, "value", "int64")))
    source = CsvSource(
        "source", path, schema, CsvLimits(4096, 1024, 256, 16, 1, 1024, 100)
    )
    return (
        source,
        LocalSnapshotStore(tmp_path / "snapshots"),
        sha256(payload).hexdigest(),
    )


def test_backend_failure_closes_active_reader_and_never_publishes(
    tmp_path, monkeypatch
):
    source, store, version = setup_source(tmp_path)
    original = CsvAdapter.read
    state = {"closed": False}

    def tracked(self, artifact, source_version, **options):
        batches = original(self, artifact, source_version, **options)
        try:
            yield from batches
        finally:
            batches.close()
            state["closed"] = True

    def fail_after_first_batch(batches, context):
        next(iter(batches))
        raise RuntimeError("backend failed")

    monkeypatch.setattr(CsvAdapter, "read", tracked)
    monkeypatch.setattr(
        "pipewhy.cli.capture.cpu_backend.fingerprint_batches", fail_after_first_batch
    )
    with pytest.raises(RuntimeError, match="backend failed"):
        scan_source(source, store, version, backend="cpu", retain="value")
    assert state["closed"]
    assert not list(store.snapshots.iterdir())


def test_logical_source_identity_is_portable_and_not_inferred(tmp_path):
    source, store, version = setup_source(tmp_path)
    before = load_capture(scan_source(source, store, version))
    second_path = tmp_path / "other.csv"
    second_path.write_bytes(source.path.read_bytes())
    same_identity = replace(source, path=second_path)
    other_identity = replace(same_identity, source_id="different")
    same = load_capture(scan_source(same_identity, store, version))
    other = load_capture(scan_source(other_identity, store, version))
    assert compare(before.observations, same.observations).overall is Status.SAME
    assert (
        compare(before.observations, other.observations).overall is Status.INCOMPARABLE
    )
    assert all(
        bundle.index.graph.context.coverage == "UNKNOWN"
        for bundle in (before, same, other)
    )
    assert all(
        not bundle.evidence and not bundle.transforms
        for bundle in (before, same, other)
    )


def test_parent_requires_matching_namespace_and_schema(tmp_path):
    source, store, version = setup_source(tmp_path)
    parent = scan_source(source, store, version)
    other = replace(source, source_id="other")
    with pytest.raises(ValueError, match="Parent snapshot"):
        scan_source(other, store, version, parent_id=parent.metadata.snapshot_id)
    changed_schema = replace(
        source,
        schema=CsvSchema((CsvField(3, "key", "text"), CsvField(1, "value", "int64"))),
    )
    with pytest.raises(ValueError, match="Parent snapshot"):
        scan_source(
            changed_schema, store, version, parent_id=parent.metadata.snapshot_id
        )
