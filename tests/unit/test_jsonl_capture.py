from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.jsonl import JsonlAdapter, JsonlSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import JsonlField, JsonlLimits, JsonlSchema
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json


def configured(tmp_path, payload):
    path = tmp_path / "rows.jsonl"
    path.write_bytes(payload)
    schema = JsonlSchema(
        (
            JsonlField(0, "n", "decimal"),
            JsonlField(1, "optional", "text", required=False, nullable=True),
        )
    )
    source = JsonlSource(
        "records", path, schema, JsonlLimits(4096, 1024, 256, 8, 1, 1024, 100, 32, 100)
    )
    return source, LocalSnapshotStore(tmp_path / "store"), sha256(payload).hexdigest()


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_jsonl_capture_has_expected_values_and_reopens_offline(
    tmp_path, backend, profile, mode, retain
):
    payload = b'{"n":1.20,"optional":null}\n{"n":2}\n'
    source, store, version = configured(tmp_path, payload)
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
    context = FingerprintContext(source.schema.identity, profile.identity, mode)
    expected = fingerprint(
        [
            encode_record([(0, Decimal("1.20")), (1, None)], profile=profile),
            encode_record([(0, Decimal("2"))], profile=profile),
        ],
        context,
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.expected_records == snapshot.metadata.returned_records == 2
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.index.graph.context.failures == (UNKNOWN_LINEAGE_FAILURE,)
    assert (bundle.retained(1) is not None) == (retain == "value")
    assert (
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["jsonl_schema"]
        == source.schema.descriptor
    )


def test_missing_and_null_remain_distinct_after_snapshot_reopen(tmp_path):
    source, store, version = configured(tmp_path, b'{"n":1}\n')
    missing = load_capture(scan_source(source, store, version))
    null_payload = b'{"n":1,"optional":null}\n'
    source.path.write_bytes(null_payload)
    present_null = load_capture(
        scan_source(source, store, sha256(null_payload).hexdigest())
    )
    source.path.unlink()
    assert (
        compare(missing.observations, present_null.observations).overall
        is Status.CHANGED
    )


def test_invalid_later_record_discards_partial_capture(tmp_path):
    payload = b'{"n":1}\n{"n":"private-value"}\n'
    source, store, version = configured(tmp_path, payload)
    snapshot = scan_source(source, store, version, retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert (
        snapshot.metadata.expected_records is None
        and snapshot.metadata.returned_records == 0
    )
    assert snapshot.metadata.failures == ("1:JSONL_INVALID_VALUE",)
    assert "private-value" not in str(snapshot.metadata.to_dict())
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_changed_source_discards_provisional_jsonl_records(tmp_path, monkeypatch):
    payload = b'{"n":1}\n{"n":2}\n'
    source, store, version = configured(tmp_path, payload)
    original = JsonlAdapter.read

    def changed(self, artifact, source_version, **options):
        with closing(original(self, artifact, source_version, **options)) as batches:
            yield next(batches)
            self.source.path.write_bytes(payload.replace(b"2", b"3"))
            yield from batches

    monkeypatch.setattr(JsonlAdapter, "read", changed)
    snapshot = scan_source(source, store, version, retain="value", batch_size=1)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:JSONL_SOURCE_CHANGED",)
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_reopen_rejects_schema_and_namespace_tampering(tmp_path):
    source, store, version = configured(tmp_path, b'{"n":1}\n')
    snapshot = scan_source(source, store, version)
    metadata = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    metadata["jsonl_schema"]["fields"][0]["name"] = "other"
    tampered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "capture_metadata": memoryview(canonical_json(metadata)),
        }
    )
    with pytest.raises(ValueError, match="identities"):
        load_capture(tampered)
    with pytest.raises(ValueError, match="identities"):
        load_capture(
            snapshot._replace(
                metadata=replace(
                    snapshot.metadata, source_namespace="pipewhy.jsonl.v1:../bad"
                )
            )
        )
