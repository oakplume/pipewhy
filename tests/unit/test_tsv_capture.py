from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json

import pytest

from pipewhy.adapters.tsv import TsvAdapter, TsvSource
from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import CsvField, CsvLimits, TsvSchema
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json


def configured(tmp_path):
    path = tmp_path / "orders.tsv"
    payload = b"name\tamount\nalpha\t2\nbeta\t3\n"
    path.write_bytes(payload)
    schema = TsvSchema((CsvField(0, "name", "text"), CsvField(1, "amount", "int64")))
    limits = CsvLimits(4096, 1024, 256, 16, 2, 1024, 100)
    return (
        TsvSource("orders", path, schema, limits),
        LocalSnapshotStore(tmp_path / "store"),
        sha256(payload).hexdigest(),
    )


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_tsv_capture_matches_independent_fingerprint_and_reopens_offline(
    tmp_path, backend, profile, mode, retain
):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(
        source,
        store,
        version,
        backend=backend,
        profile=profile,
        mode=mode,
        retain=retain,
    )
    source.path.unlink()
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    assert snapshot.metadata.source_namespace == "pipewhy.tsv.v1:orders"
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.expected_records == snapshot.metadata.returned_records == 2
    context = FingerprintContext(source.schema.identity, profile.identity, mode)
    expected = fingerprint(
        [
            encode_record([(0, "alpha"), (1, 2)], profile=profile),
            encode_record([(0, "beta"), (1, 3)], profile=profile),
        ],
        context,
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.index.graph.context.failures == (UNKNOWN_LINEAGE_FAILURE,)
    assert not bundle.evidence and not bundle.transforms
    assert (bundle.retained(1) is not None) == (retain == "value")
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    assert control["tsv_schema"] == source.schema.descriptor


def test_failed_midstream_tsv_discards_provisional_records(tmp_path, monkeypatch):
    source, store, version = configured(tmp_path)
    original = TsvAdapter.read

    def changed_read(self, artifact, source_version, **kwargs):
        with closing(
            original(
                self, artifact, source_version, batch_size=1, profile=kwargs["profile"]
            )
        ) as batches:
            yield next(batches)
            self.source.path.write_bytes(b"name\tamount\nalpha\t2\nbeta\t4\n")
            yield from batches

    monkeypatch.setattr(TsvAdapter, "read", changed_read)
    snapshot = scan_source(source, store, version, retain="value")
    bundle = load_capture(snapshot)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.expected_records is None
    assert snapshot.metadata.returned_records == 0
    assert "TSV_SOURCE_CHANGED" in snapshot.metadata.failures[0]
    assert not snapshot.arrays["c6_fingerprint_words"]
    assert all(
        not snapshot.arrays["record_" + key]
        for key in ("artifact_id", "words", "offsets", "lengths")
    )
    assert bundle.retained(1) is None


def test_missing_tsv_is_an_explicit_failed_observation(tmp_path):
    source, store, version = configured(tmp_path)
    source.path.unlink()
    snapshot = scan_source(source, store, version)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.expected_records is None
    assert "TSV_SOURCE_UNAVAILABLE" in snapshot.metadata.failures[0]
    assert (
        load_capture(
            store.open(snapshot.metadata.snapshot_id)
        ).index.graph.context.coverage
        == "UNKNOWN"
    )


@pytest.mark.parametrize("change", ["schema", "lineage", "format"])
def test_reopen_rejects_changed_capture_policy(tmp_path, change):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(source, store, version)
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    if change == "schema":
        control["tsv_schema"]["fields"][0]["name"] = "different"
    elif change == "lineage":
        control["lineage_failures"] = []
    else:
        control["format"] = "pipewhy.unknown-capture"
    altered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "capture_metadata": memoryview(canonical_json(control)),
        }
    )
    with pytest.raises(ValueError):
        load_capture(altered)


@pytest.mark.parametrize(
    "changes",
    [
        {"source_version": "main"},
        {"source_namespace": "pipewhy.tsv.v1:../bad"},
        {"source_consistency": "unverified"},
    ],
)
def test_reopen_rejects_changed_tsv_identity(tmp_path, changes):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(source, store, version)
    with pytest.raises(ValueError):
        load_capture(snapshot._replace(metadata=replace(snapshot.metadata, **changes)))
