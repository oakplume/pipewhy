from dataclasses import replace
from hashlib import sha256
import json

import pytest

from pipewhy.fingerprint.records import ALGORITHM_ID, FingerprintContext, Mode
from pipewhy.snapshots.arrays import ArrayDescriptor
from pipewhy.snapshots.manifest import (
    SnapshotMetadata,
    manifest_bytes,
    parse_manifest,
    write_manifest,
)

CONTEXT = FingerprintContext(sha256(b"field 0 uint64").hexdigest())
ARRAY = ArrayDescriptor("state", "uint64", 8, 64, sha256(bytes(64)).hexdigest())


def capture(**changes):
    baseline = SnapshotMetadata(
        snapshot_id="a" * 32,
        source_namespace="fixture",
        source_version="baseline-v1",
        source_consistency="captured-immutable-version",
        scope="artifact:2",
        started_at_ns=2**63,
        finished_at_ns=2**63 + 1,
        context=CONTEXT,
        resolution="record",
        coverage="COMPLETE",
        expected_records=2,
        returned_records=2,
    )
    return replace(baseline, **changes)


@pytest.mark.parametrize(
    "status,expected,returned,failures",
    [
        ("COMPLETE", 2, 2, ()),
        ("PARTIAL", 2, 1, ("INJECTED_READ_FAILURE: artifact3",)),
        ("PARTIAL", None, 1, ("DISCOVERY_INCOMPLETE",)),
        ("UNAVAILABLE", None, 0, ("UNKNOWN_VERSION",)),
    ],
)
@pytest.mark.parametrize("resolution", ["dataset", "record", "value"])
def test_manifest_retains_history_context_precision_and_coverage(
    status, expected, returned, failures, resolution
):
    metadata = capture(
        coverage=status,
        expected_records=expected,
        returned_records=returned,
        failures=failures,
        resolution=resolution,
        parent_id="b" * 32,
    )
    payload = manifest_bytes(metadata, {"state": ARRAY})
    restored, arrays = parse_manifest(payload)
    assert restored == metadata
    assert arrays == {"state": ARRAY}
    document = json.loads(payload)
    assert document["snapshot"]["started_at_ns"] == "9223372036854775808"
    assert document["snapshot"]["finished_at_ns"] == "9223372036854775809"
    assert document["snapshot"]["fingerprint"]["algorithm_id"] == ALGORITHM_ID
    assert document["snapshot"]["fingerprint"]["context_id"] == CONTEXT.identity
    assert document["snapshot"]["coverage"]["expected_records"] == (
        None if expected is None else str(expected)
    )
    assert manifest_bytes(restored, arrays) == payload


def test_manifest_writer_is_exclusive_canonical_and_checksum_covers_exact_bytes(
    tmp_path,
):
    metadata = capture()
    checksum = write_manifest(tmp_path, metadata, {"state": ARRAY})
    payload = (tmp_path / "manifest.json").read_bytes()
    assert checksum == sha256(payload).hexdigest()
    assert payload == manifest_bytes(metadata, {"state": ARRAY})
    assert b": " not in payload
    with pytest.raises(FileExistsError):
        write_manifest(tmp_path, metadata, {"state": ARRAY})


@pytest.mark.parametrize(
    "field,value,message",
    [
        ("snapshot_id", "../escape", "Snapshot ID"),
        ("snapshot_id", "A" * 32, "Snapshot ID"),
        ("snapshot_id", None, "Snapshot ID"),
        ("parent_id", "a" * 32, "own parent"),
        ("parent_id", "bad", "Snapshot ID"),
        ("source_version", "", "nonempty strings"),
        ("source_namespace", None, "nonempty strings"),
        ("started_at_ns", True, "must be uint64"),
        ("finished_at_ns", 2**64, "must be uint64"),
        ("finished_at_ns", 0, "precedes start"),
        ("context", None, "fingerprint context"),
        ("resolution", "unrecorded", "resolution"),
        ("coverage", "UNKNOWN", "coverage"),
        ("failures", [], "immutable tuple"),
        ("failures", ("",), "nonempty strings"),
        ("expected_records", True, "must be uint64"),
        ("returned_records", -1, "must be uint64"),
        ("returned_records", 3, "exceed expected"),
        ("expected_records", None, "matching known counts"),
        ("returned_records", 1, "matching known counts"),
        ("failures", ("READ_FAILED",), "matching known counts"),
        ("coverage", "PARTIAL", "explicit failures"),
        ("coverage", "UNAVAILABLE", "explicit failures"),
    ],
)
def test_inconsistent_capture_metadata_fails(field, value, message):
    with pytest.raises(ValueError, match=message):
        replace(capture(), **{field: value})


def test_unavailable_cannot_claim_returned_records_and_text_must_encode():
    with pytest.raises(ValueError, match="consistent counts"):
        capture(coverage="UNAVAILABLE", failures=("FAILED",), returned_records=1)
    with pytest.raises(UnicodeEncodeError):
        capture(source_version="\ud800")


@pytest.mark.parametrize(
    "path,value,message",
    [
        (["format"], "other", "format or version"),
        (["version"], 2, "format or version"),
        (["version"], True, "format or version"),
        (["version"], 1.0, "format or version"),
        (["extra"], "ignored", "manifest field set"),
        (["snapshot"], None, "metadata field set"),
        (["snapshot", "extra"], "ignored", "metadata field set"),
        (["snapshot", "coverage"], None, "coverage field set"),
        (["snapshot", "fingerprint"], None, "fingerprint field set"),
        (["snapshot", "fingerprint", "algorithm"], "future", "algorithm or mismatched"),
        (
            ["snapshot", "fingerprint", "algorithm_id"],
            "0" * 64,
            "algorithm or mismatched",
        ),
        (
            ["snapshot", "fingerprint", "context_id"],
            "0" * 64,
            "algorithm or mismatched",
        ),
        (
            ["snapshot", "coverage", "failures"],
            "READ_FAILED",
            "failures must be a list",
        ),
        (["snapshot", "started_at_ns"], 1, "decimal strings"),
        (["arrays"], [], "named mapping"),
        (["arrays", "state"], None, "Array metadata field set"),
    ],
)
def test_reader_rejects_unknown_or_reinterpreted_manifest_fields(path, value, message):
    document = json.loads(manifest_bytes(capture(), {"state": ARRAY}))
    target = document
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    with pytest.raises(ValueError, match=message):
        parse_manifest(json.dumps(document).encode("utf-8"))


def test_duplicate_keys_and_nonobject_manifests_fail():
    payload = manifest_bytes(capture(), {"state": ARRAY})
    duplicate = payload.replace(b'"version":1', b'"version":1,"version":1')
    with pytest.raises(ValueError, match="Duplicate manifest key"):
        parse_manifest(duplicate)
    for payload in (b"[]", b"null"):
        with pytest.raises(ValueError, match="manifest field set"):
            parse_manifest(payload)
    with pytest.raises(json.JSONDecodeError):
        parse_manifest(b"{invalid")


def test_array_aliases_and_missing_retained_data_fail():
    with pytest.raises(ValueError, match="names disagree"):
        manifest_bytes(capture(), {"alias": ARRAY})
    with pytest.raises(ValueError, match="require retained array"):
        manifest_bytes(capture(), {})
    empty = capture(expected_records=0, returned_records=0)
    assert parse_manifest(manifest_bytes(empty, {})) == (empty, {})


def test_order_mode_and_unicode_source_metadata_round_trip():
    ordered = FingerprintContext(CONTEXT.schema_id, mode=Mode.ORDERED)
    metadata = capture(context=ordered, source_namespace="源", scope="é")
    payload = manifest_bytes(metadata, {"state": ARRAY})
    assert "源".encode("utf-8") in payload
    assert parse_manifest(payload)[0] == metadata
