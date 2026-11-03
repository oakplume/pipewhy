from dataclasses import replace
from hashlib import sha256
import json
import platform
import sys

import pytest

from pipewhy.adapters.avro import AvroAdapter, AvroSource
from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import AvroField, AvroWorkerLimits
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json
from tests.unit.test_avro_container import limits, make_file, schema

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def configured(tmp_path):
    content = make_file(tmp_path)
    worker = AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000)
    return (
        AvroSource("orders", tmp_path / "rows.avro", schema(), limits(), worker),
        LocalSnapshotStore(tmp_path / "store"),
        sha256(content).hexdigest(),
    )


def test_discovery_does_not_read_source_and_lineage_remains_unknown(tmp_path):
    source, _, _ = configured(tmp_path)
    source.path.unlink()
    adapter = AvroAdapter(source)
    assert adapter.source.kind == "avro"
    assert adapter.discover().coverage == "COMPLETE"
    assert adapter.discover().namespace == "pipewhy.avro.v1:orders"
    assert adapter.capabilities().scalar_types == ("long", "string")
    assert adapter.lineage().failures == (UNKNOWN_LINEAGE_FAILURE,)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_avro_capture_reopens_and_matches_expected_records(tmp_path, profile, retain):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(source, store, version, profile=profile, retain=retain)
    source.path.unlink()
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    expected = fingerprint(
        [
            encode_record([(1, -1), (2, "café")], profile=profile),
            encode_record([(1, 2), (2, None)], profile=profile),
        ],
        FingerprintContext(source.schema.identity, profile.identity, Mode.MULTISET),
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.expected_records == snapshot.metadata.returned_records == 2
    assert (bundle.retained(1) is not None) == (retain == "value")
    assert (
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["avro_schema"]
        == source.schema.descriptor
    )
    assert bundle.index.graph.context.coverage == "UNKNOWN"


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_source_failure_and_changed_schema_are_explicit(tmp_path):
    source, store, version = configured(tmp_path)
    missing = scan_source(source, store, "0" * 64, retain="value")
    assert (
        missing.metadata.coverage == "UNAVAILABLE"
        and not missing.arrays["record_words"]
    )
    assert missing.metadata.failures == ("1:AVRO_SOURCE_VERSION_MISMATCH",)
    first = load_capture(scan_source(source, store, version))
    changed = replace(
        source.schema,
        fields=(AvroField(9, "id", "long"), AvroField(2, "label", "string", True)),
    )
    second = load_capture(scan_source(replace(source, schema=changed), store, version))
    assert (
        compare(first.observations, second.observations).overall is Status.INCOMPARABLE
    )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_reopening_rejects_tampered_schema_identity(tmp_path):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(source, store, version)
    data = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    data["avro_schema"]["fields"][0]["id"] = 9
    altered = snapshot._replace(
        arrays={**snapshot.arrays, "capture_metadata": memoryview(canonical_json(data))}
    )
    with pytest.raises(ValueError, match="identities"):
        load_capture(altered)
