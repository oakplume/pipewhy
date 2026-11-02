from array import array
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from threading import Barrier

import pytest

from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import (
    LocalSnapshotStore,
    SnapshotMetadata,
    StorageIntegrityError,
)
from pipewhy.snapshots import (
    arrays as array_module,
    manifest as manifest_module,
    store as store_module,
)

CONTEXT = FingerprintContext(sha256(b"field 0 uint64").hexdigest())
STATE = fingerprint([encode_record([(0, 42)]), encode_record([(0, 7)])], CONTEXT)
BASE = SnapshotMetadata(
    "a" * 32,
    "fixture",
    "baseline-v1",
    "captured-immutable-version",
    "artifact:2",
    1,
    2,
    CONTEXT,
    "dataset",
    "COMPLETE",
    2,
    2,
)


def rewrite_json(path, mutate):
    document = json.loads(path.read_bytes())
    mutate(document)
    payload = manifest_module.canonical_json(document)
    path.write_bytes(payload)
    if path.name == "manifest.json":
        (path.parent / "complete.sha256").write_bytes(
            sha256(payload).hexdigest().encode("ascii") + b"\n"
        )


def test_publish_reopens_exact_readonly_context_and_array_bytes(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    original = STATE.words
    result = store.publish(
        BASE, {"fingerprint": original, "source_keys": array("Q", [0, 1])}
    )
    assert result.metadata == BASE
    assert (
        FingerprintState.from_words(
            result.metadata.context, result.arrays["fingerprint"]
        )
        == STATE
    )
    assert result.arrays["source_keys"].tolist() == [0, 1]
    assert all(view.readonly for view in result.arrays.values())
    assert store.list_snapshots() == (BASE.snapshot_id,)
    assert store.inspect_incomplete() == ()
    original[0] = 99
    assert store.open(BASE.snapshot_id).arrays["fingerprint"][0] == 1
    with pytest.raises(TypeError):
        result.arrays["fingerprint"][0] = 99
    assert not hasattr(result.arrays, "__setitem__")
    result.arrays["fingerprint"].release()
    assert store.open(BASE.snapshot_id).arrays["fingerprint"][0] == 1


def test_parent_and_history_are_retained_without_overwriting(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    child = replace(
        BASE,
        snapshot_id="b" * 32,
        parent_id=BASE.snapshot_id,
        source_version="mutation-v1",
    )
    assert store.publish(child, {"fingerprint": STATE.words}).metadata == child
    assert store.open(BASE.snapshot_id).metadata.source_version == "baseline-v1"
    assert store.list_snapshots() == (BASE.snapshot_id, child.snapshot_id)
    with pytest.raises(FileExistsError, match="already published"):
        store.publish(BASE, {"fingerprint": STATE.words})
    assert store.inspect_incomplete() == ()


@pytest.mark.parametrize("resolution", ["dataset", "record", "value"])
def test_historical_resolution_and_partial_capture_limits_are_exposed_exactly(
    tmp_path, resolution
):
    store = LocalSnapshotStore(tmp_path)
    original_arrays = {"fingerprint": STATE.words}
    if resolution != "dataset":
        records = [encode_record([(0, value)]) for value in (42, 7)]
        original_arrays.update(
            record_words=array(
                "Q", (word for record in records for word in record.words)
            ),
            record_offsets=array("Q", [0, len(records[0].words)]),
            record_lengths=array("Q", [len(record.words) for record in records]),
        )
    baseline = replace(BASE, resolution=resolution)
    store.publish(baseline, original_arrays)
    new_context = FingerprintContext(
        sha256(b"field 0: signed int64 source width").hexdigest()
    )
    changed = fingerprint([encode_record([(0, 99)])], new_context)
    partial = replace(
        BASE,
        snapshot_id="b" * 32,
        parent_id=BASE.snapshot_id,
        source_version="mutation-v1",
        context=new_context,
        coverage="PARTIAL",
        returned_records=1,
        failures=("READ_FAILED: record1",),
    )
    store.publish(partial, {"fingerprint": changed.words})
    old, new = store.open(BASE.snapshot_id), store.open(partial.snapshot_id)
    assert old.metadata.resolution == resolution
    assert old.metadata.source_version == "baseline-v1"
    assert old.metadata.coverage == "COMPLETE"
    assert old.metadata.returned_records == 2
    assert new.metadata.parent_id == old.metadata.snapshot_id
    assert new.metadata.source_version == "mutation-v1"
    assert new.metadata.coverage == "PARTIAL"
    assert new.metadata.expected_records == 2
    assert new.metadata.returned_records == 1
    assert new.metadata.failures == ("READ_FAILED: record1",)
    assert old.metadata.context != new.metadata.context
    assert (
        FingerprintState.from_words(old.metadata.context, old.arrays["fingerprint"])
        == STATE
    )
    assert (
        FingerprintState.from_words(new.metadata.context, new.arrays["fingerprint"])
        == changed
    )
    assert ("record_words" in old.arrays) == (resolution != "dataset")


def test_unavailable_and_empty_captures_stay_distinct(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    unavailable = replace(
        BASE,
        coverage="UNAVAILABLE",
        returned_records=0,
        expected_records=None,
        failures=("UNKNOWN_VERSION",),
    )
    empty = replace(BASE, snapshot_id="b" * 32, expected_records=0, returned_records=0)
    assert store.publish(unavailable, {}).metadata.coverage == "UNAVAILABLE"
    assert store.publish(empty, {}).metadata.coverage == "COMPLETE"
    assert store.open(unavailable.snapshot_id).metadata.expected_records is None
    assert store.open(empty.snapshot_id).metadata.expected_records == 0


def test_invalid_input_or_unknown_parent_creates_no_attempt(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(FileNotFoundError, match="not published"):
        store.publish(replace(BASE, parent_id="b" * 32), {"fingerprint": STATE.words})
    with pytest.raises(ValueError, match="Array names"):
        store.publish(BASE, {"../escape": STATE.words})
    with pytest.raises(ValueError, match="require retained array"):
        store.publish(BASE, {})
    with pytest.raises(ValueError, match="Snapshot ID"):
        store.open("../escape")
    assert store.list_snapshots() == ()
    assert store.inspect_incomplete() == ()


@pytest.mark.parametrize(
    "filename",
    ["intent.json", "array-fingerprint.bin", "manifest.json", "complete.sha256"],
)
def test_failed_writes_preserve_attempt_without_publishing(
    tmp_path, monkeypatch, filename
):
    store = LocalSnapshotStore(tmp_path)
    original = array_module.write_bytes

    def failed_write(path, payload):
        if path.name == filename:
            raise OSError(f"injected write failure: {filename}")
        original(path, payload)

    monkeypatch.setattr(store_module, "write_bytes", failed_write)
    monkeypatch.setattr(manifest_module, "write_bytes", failed_write)
    with pytest.raises(OSError, match="injected write failure"):
        store.publish(BASE, {"fingerprint": STATE.words})
    assert store.list_snapshots() == ()
    attempts = store.inspect_incomplete()
    assert len(attempts) == 1
    assert attempts[0].phase == (
        "UNAVAILABLE" if filename == "intent.json" else "STAGING"
    )
    assert attempts[0].path.exists()
    with pytest.raises(FileNotFoundError):
        store.open(BASE.snapshot_id)


@pytest.mark.parametrize("fail_at", [1, 2, 3, 4])
def test_failed_file_sync_never_publishes_false_completion(
    tmp_path, monkeypatch, fail_at
):
    store = LocalSnapshotStore(tmp_path)
    original = store_module.os.fsync
    calls = 0

    def failed_sync(descriptor):
        nonlocal calls
        calls += 1
        if calls == fail_at:
            raise OSError("injected fsync failure")
        original(descriptor)

    monkeypatch.setattr(store_module.os, "fsync", failed_sync)
    with pytest.raises(OSError, match="injected fsync failure"):
        store.publish(BASE, {"fingerprint": STATE.words})
    assert store.list_snapshots() == ()
    assert len(store.inspect_incomplete()) == 1
    assert store.inspect_incomplete()[0].phase == (
        "VALIDATED" if fail_at == 4 else "STAGING"
    )


@pytest.mark.parametrize("operation", ["directory_sync", "rename"])
def test_prepublication_finalize_failure_leaves_validated_attempt(
    tmp_path, monkeypatch, operation
):
    store = LocalSnapshotStore(tmp_path)

    def failure(*args):
        raise OSError("injected finalize failure")

    if operation == "rename":
        monkeypatch.setattr(store_module.os, "rename", failure)
    else:
        monkeypatch.setattr(store_module, "_sync_directory", failure)
    with pytest.raises(OSError, match="injected finalize failure"):
        store.publish(BASE, {"fingerprint": STATE.words})
    assert store.list_snapshots() == ()
    attempts = store.inspect_incomplete()
    assert len(attempts) == 1
    assert attempts[0].phase == "VALIDATED"
    assert attempts[0].snapshot_id == BASE.snapshot_id
    assert attempts[0].error is None
    assert store.inspect_incomplete() == attempts


def test_postcommit_sync_error_preserves_valid_published_data(tmp_path, monkeypatch):
    store = LocalSnapshotStore(tmp_path)
    original = store_module._sync_directory

    def failure(path):
        if path == store.snapshots:
            raise OSError("postcommit durability failure")
        original(path)

    monkeypatch.setattr(store_module, "_sync_directory", failure)
    with pytest.raises(OSError, match="postcommit durability failure"):
        store.publish(BASE, {"fingerprint": STATE.words})
    assert store.open(BASE.snapshot_id).metadata == BASE
    assert store.list_snapshots() == (BASE.snapshot_id,)
    assert store.inspect_incomplete() == ()


@pytest.mark.parametrize(
    "target,payload,message",
    [
        ("array-fingerprint.bin", bytes(64), "checksum"),
        ("array-fingerprint.bin", bytes(63), "size mismatch"),
        ("manifest.json", b"{}", "manifest checksum"),
        ("complete.sha256", b"0" * 64 + b"\n", "manifest checksum"),
    ],
)
def test_reopening_corrupted_storage_fails(tmp_path, target, payload, message):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    (store.snapshots / BASE.snapshot_id / target).write_bytes(payload)
    with pytest.raises(StorageIntegrityError, match=message):
        store.open(BASE.snapshot_id)
    with pytest.raises(StorageIntegrityError):
        store.list_snapshots()


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_file_inventory_is_exact(tmp_path, change):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    directory = store.snapshots / BASE.snapshot_id
    if change == "missing":
        (directory / "array-fingerprint.bin").unlink()
    else:
        (directory / "unexpected.bin").write_bytes(b"unexpected")
    with pytest.raises(StorageIntegrityError, match="inventory mismatch"):
        store.open(BASE.snapshot_id)


@pytest.mark.parametrize(
    "target,key,value,message",
    [
        ("manifest.json", "version", 2, "format or version"),
        ("manifest.json", "array_schema_version", "2.0", "array schema version"),
        ("intent.json", "version", 2, "staging intent"),
        ("intent.json", "snapshot_id", "b" * 32, "intent identity mismatch"),
    ],
)
def test_recomputed_checksums_do_not_bypass_format_or_identity_checks(
    tmp_path, target, key, value, message
):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    path = store.snapshots / BASE.snapshot_id / target
    rewrite_json(path, lambda document: document.__setitem__(key, value))
    with pytest.raises(ValueError, match=message):
        store.open(BASE.snapshot_id)


def test_manifest_identity_must_match_directory_and_intent(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    path = store.snapshots / BASE.snapshot_id / "manifest.json"
    rewrite_json(
        path, lambda document: document["snapshot"].__setitem__("snapshot_id", "b" * 32)
    )
    with pytest.raises(StorageIntegrityError, match="manifest identity mismatch"):
        store.open(BASE.snapshot_id)


def test_incomplete_inspection_reports_invalid_and_unavailable_attempts(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    absent = store.staging / ("1" * 32)
    absent.mkdir()
    invalid = store.staging / ("2" * 32)
    invalid.mkdir()
    (invalid / "intent.json").write_bytes(b"{invalid")
    mismatched = store.staging / ("3" * 32)
    mismatched.mkdir()
    intent = {
        "format": "pipewhy.staging",
        "version": 1,
        "snapshot_id": BASE.snapshot_id,
        "attempt_id": "4" * 32,
    }
    (mismatched / "intent.json").write_bytes(manifest_module.canonical_json(intent))
    attempts = store.inspect_incomplete()
    assert [attempt.phase for attempt in attempts] == [
        "UNAVAILABLE",
        "INVALID",
        "INVALID",
    ]
    assert all(attempt.error for attempt in attempts)
    assert attempts[2].snapshot_id == BASE.snapshot_id
    diagnostic = attempts[2].error
    assert diagnostic is not None
    assert "identity mismatch" in diagnostic
    assert all(attempt.path.exists() for attempt in attempts)


def test_concurrent_writers_publish_only_one_immutable_snapshot(tmp_path, monkeypatch):
    store = LocalSnapshotStore(tmp_path)
    barrier = Barrier(2)
    original = store_module.os.rename

    def concurrent_rename(source, destination):
        barrier.wait(timeout=10)
        original(source, destination)

    monkeypatch.setattr(store_module.os, "rename", concurrent_rename)
    successes, failures = [], []
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(store.publish, BASE, {"fingerprint": STATE.words})
            for _ in range(2)
        ]
        for future in futures:
            try:
                successes.append(future.result(timeout=20))
            except OSError as error:
                failures.append(error)
    assert len(successes) == len(failures) == 1
    assert store.list_snapshots() == (BASE.snapshot_id,)
    assert (
        FingerprintState.from_words(
            CONTEXT, store.open(BASE.snapshot_id).arrays["fingerprint"]
        )
        == STATE
    )
    assert len(store.inspect_incomplete()) == 1
    assert store.inspect_incomplete()[0].phase == "VALIDATED"


def test_validated_stage_is_invisible_until_directory_publication(
    tmp_path, monkeypatch
):
    store = LocalSnapshotStore(tmp_path)
    original = store_module.os.rename
    seen = []

    def observe_before_rename(source, destination):
        assert store.list_snapshots() == ()
        with pytest.raises(FileNotFoundError):
            store.open(BASE.snapshot_id)
        attempts = store.inspect_incomplete()
        assert len(attempts) == 1
        assert attempts[0].phase == "VALIDATED"
        seen.append(attempts[0].snapshot_id)
        original(source, destination)

    monkeypatch.setattr(store_module.os, "rename", observe_before_rename)
    store.publish(BASE, {"fingerprint": STATE.words})
    assert seen == [BASE.snapshot_id]
    assert store.list_snapshots() == (BASE.snapshot_id,)


@pytest.mark.parametrize(
    "name",
    [
        "snapshots",
        "intent.json",
        "manifest.json",
        "complete.sha256",
        "array-fingerprint.bin",
    ],
)
def test_symbolic_paths_are_rejected_without_consumption(tmp_path, monkeypatch, name):
    store = LocalSnapshotStore(tmp_path)
    store.publish(BASE, {"fingerprint": STATE.words})
    original = Path.is_symlink
    monkeypatch.setattr(
        Path, "is_symlink", lambda path: path.name == name or original(path)
    )
    with pytest.raises(StorageIntegrityError, match="symbolic link"):
        if name == "snapshots":
            LocalSnapshotStore(tmp_path)
        else:
            store.open(BASE.snapshot_id)
