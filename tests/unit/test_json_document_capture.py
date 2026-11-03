from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.json_document import JsonDocumentAdapter, JsonDocumentSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import JsonDocumentLimits, JsonDocumentSchema, JsonField
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json


def configured(tmp_path, payload, framing="array"):
    path = tmp_path / "input.json"
    path.write_bytes(payload)
    schema = JsonDocumentSchema(
        (
            JsonField(0, "amount", "decimal"),
            JsonField(1, "note", "text", required=False, nullable=True),
        ),
        framing,
    )
    limits = JsonDocumentLimits(4096, 4096, 256, 8, 1, 1024, 100, 32, 100)
    return (
        JsonDocumentSource("orders", path, schema, limits),
        LocalSnapshotStore(tmp_path / "store"),
        sha256(payload).hexdigest(),
    )


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_json_document_capture_reopens_and_matches_expected_records(
    tmp_path, backend, profile, mode, retain
):
    payload = b'[{"amount":1.20,"note":null},{"amount":2}]'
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
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["json_document_schema"]
        == source.schema.descriptor
    )


def test_schema_framing_is_part_of_comparison_identity(tmp_path):
    source, store, version = configured(tmp_path, b'[{"amount":1}]')
    array = load_capture(scan_source(source, store, version))
    payload = b'{"amount":1}'
    source.path.write_bytes(payload)
    object_source = replace(source, schema=replace(source.schema, framing="object"))
    obj = load_capture(scan_source(object_source, store, sha256(payload).hexdigest()))
    assert compare(array.observations, obj.observations).overall is Status.INCOMPARABLE


def test_invalid_record_discards_provisional_values(tmp_path):
    payload = b'[{"amount":1},{"amount":"private-value"}]'
    source, store, version = configured(tmp_path, payload)
    snapshot = scan_source(source, store, version, retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert (
        snapshot.metadata.expected_records is None
        and snapshot.metadata.returned_records == 0
    )
    assert snapshot.metadata.failures == ("1:JSON_INVALID_VALUE",)
    assert "private-value" not in str(snapshot.metadata.to_dict())
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_changed_source_discards_provisional_document_records(tmp_path, monkeypatch):
    payload = b'[{"amount":1},{"amount":2}]'
    source, store, version = configured(tmp_path, payload)
    original = JsonDocumentAdapter.read

    def changed(self, artifact, source_version, **options):
        with closing(original(self, artifact, source_version, **options)) as batches:
            yield next(batches)
            self.source.path.write_bytes(payload.replace(b"2", b"3"))
            yield from batches

    monkeypatch.setattr(JsonDocumentAdapter, "read", changed)
    snapshot = scan_source(source, store, version, retain="value", batch_size=1)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:JSON_SOURCE_CHANGED",)
    assert (
        not snapshot.arrays["record_words"]
        and not snapshot.arrays["c6_fingerprint_words"]
    )
    assert load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is None


def test_reopen_rejects_changed_schema_and_namespace(tmp_path):
    source, store, version = configured(tmp_path, b'[{"amount":1}]')
    snapshot = scan_source(source, store, version)
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    control["json_document_schema"]["framing"] = "object"
    altered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "capture_metadata": memoryview(canonical_json(control)),
        }
    )
    with pytest.raises(ValueError, match="identities"):
        load_capture(altered)
    with pytest.raises(ValueError, match="identities"):
        load_capture(
            snapshot._replace(
                metadata=replace(
                    snapshot.metadata,
                    source_namespace="pipewhy.json-document.v1:../bad",
                )
            )
        )
