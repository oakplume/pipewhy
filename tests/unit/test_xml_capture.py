from hashlib import sha256
from pathlib import Path
import json
import platform
import sys

import pytest

from pipewhy.adapters.xml import XmlAdapter, XmlSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import XmlField, XmlLimits, XmlName, XmlSchema, XmlWorkerLimits
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def configured(tmp_path):
    schema = XmlSchema(
        XmlName("urn:x", "root"),
        XmlName("urn:x", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:x", "name"), "element", "text", False),
        ),
    )
    limits = XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10)
    source = XmlSource(
        "orders",
        tmp_path / "orders.xml",
        schema,
        limits,
        XmlWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
    )
    return source, LocalSnapshotStore(tmp_path / "store")


def take(source, store, data, **options):
    source.path.write_bytes(data)
    return load_capture(
        scan_source(source, store, sha256(data).hexdigest(), retain="value", **options)
    )


def test_adapter_discovers_scope_without_opening_file(tmp_path):
    source, _ = configured(tmp_path)
    adapter = XmlAdapter(source)
    assert adapter.discover().namespace == "pipewhy.xml.v1:orders"
    assert adapter.discover().coverage == "COMPLETE"
    assert adapter.lineage().coverage == "UNKNOWN"
    assert adapter.capabilities().consistency == "verified-local-sha256"
    assert not source.path.exists()


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_capture_preserves_optional_fields_and_reopens_offline(tmp_path, profile):
    source, store = configured(tmp_path)
    first = take(
        source,
        store,
        b'<root xmlns="urn:x"><row id="1"><name/></row></root>',
        profile=profile,
    )
    second = take(
        source, store, b'<root xmlns="urn:x"><row id="1"/></root>', profile=profile
    )
    same = take(
        source,
        store,
        b'<root xmlns="urn:x"><row id="1"><name/></row></root>',
        profile=profile,
    )
    source.path.unlink()
    assert compare(first.observations, second.observations).overall is Status.CHANGED
    assert compare(first.observations, same.observations).overall is Status.SAME
    assert first.snapshot.metadata.returned_records == 1
    assert first.retained(1) is not None
    assert (
        json.loads(bytes(first.snapshot.arrays["capture_metadata"]))["xml_schema"]
        == source.schema.descriptor
    )
    assert (
        load_capture(store.open(first.snapshot.metadata.snapshot_id)).retained(1)
        is not None
    )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_invalid_entity_never_retains_records_and_retry_recovers(tmp_path):
    source, store = configured(tmp_path)
    valid = b'<root xmlns="urn:x"><row id="1"/></root>'
    good = take(source, store, valid)
    failed = take(
        source,
        store,
        b'<!DOCTYPE root [<!ENTITY x "bad">]><root xmlns="urn:x">&x;</root>',
    )
    recovered = take(source, store, valid)
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.snapshot.metadata.returned_records == 0
    assert failed.retained(1) is None
    assert compare(good.observations, failed.observations).overall is Status.UNKNOWN
    assert compare(good.observations, recovered.observations).overall is Status.SAME
