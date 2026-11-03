from hashlib import sha256
from dataclasses import replace

import pytest

from pipewhy.adapters.csv import CsvSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.formats import CsvField, CsvLimits, CsvSchema
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore


def fixture(tmp_path):
    path = tmp_path / "data.csv"
    schema = CsvSchema((CsvField(0, "text", "text"),))
    source = CsvSource(
        "shared", path, schema, CsvLimits(4096, 1024, 256, 16, 4, 1024, 100)
    )
    return source, LocalSnapshotStore(tmp_path / "snapshots")


def capture(source, store, payload, **options):
    source.path.write_bytes(payload)
    return load_capture(
        scan_source(source, store, sha256(payload).hexdigest(), **options)
    )


def test_offline_compare_detects_real_changes_and_recovers(tmp_path):
    source, store = fixture(tmp_path)
    first = capture(source, store, b"text\nfirst\n", retain="value")
    second = capture(
        source,
        store,
        b"text\nsecond\n",
        retain="value",
        parent_id=first.snapshot.metadata.snapshot_id,
    )
    same = capture(source, store, b"text\nfirst\n", retain="value")
    source.path.unlink()
    assert compare(first.observations, second.observations).overall is Status.CHANGED
    assert compare(first.observations, same.observations).overall is Status.SAME
    assert (
        store.open(first.snapshot.metadata.snapshot_id).metadata
        == first.snapshot.metadata
    )


def test_strict_default_and_opt_in_logical_comparisons(tmp_path):
    source, store = fixture(tmp_path)
    composed = "text\né\n".encode()
    decomposed = "text\ne\u0301\n".encode()
    strict_a = capture(source, store, composed)
    strict_b = capture(source, store, decomposed)
    logical_a = capture(source, store, composed, profile=Profile.LOGICAL)
    logical_b = capture(source, store, decomposed, profile=Profile.LOGICAL)
    assert (
        compare(strict_a.observations, strict_b.observations).overall is Status.CHANGED
    )
    assert (
        compare(logical_a.observations, logical_b.observations).overall is Status.SAME
    )
    assert (
        compare(strict_a.observations, logical_a.observations).overall
        is Status.INCOMPARABLE
    )


def test_schema_changes_are_incomparable_and_empty_csv_is_complete(tmp_path):
    source, store = fixture(tmp_path)
    empty = capture(source, store, b"text\n", retain="value")
    assert empty.snapshot.metadata.coverage == "COMPLETE"
    assert empty.snapshot.metadata.returned_records == 0
    assert empty.retained(1) is not None
    changed_schema = replace(source, schema=CsvSchema((CsvField(1, "text", "text"),)))
    other = capture(changed_schema, store, b"text\n")
    assert (
        compare(empty.observations, other.observations).overall is Status.INCOMPARABLE
    )


@pytest.mark.parametrize(
    "bad_payload", [b"text\n\xff\n", b'text\n"unterminated\n', b"wrong-header\n"]
)
def test_failed_input_remains_unknown_and_later_good_capture_recovers(
    tmp_path, bad_payload
):
    source, store = fixture(tmp_path)
    good = capture(source, store, b"text\nvalid\n")
    failed = capture(source, store, bad_payload)
    recovered = capture(source, store, b"text\nvalid\n")
    assert failed.snapshot.metadata.coverage == "UNAVAILABLE"
    assert failed.snapshot.metadata.returned_records == 0
    assert failed.snapshot.metadata.expected_records is None
    assert failed.snapshot.metadata.failures
    assert compare(good.observations, failed.observations).overall is Status.UNKNOWN
    assert compare(good.observations, recovered.observations).overall is Status.SAME
    assert failed.index.graph.context.coverage == "UNKNOWN"
