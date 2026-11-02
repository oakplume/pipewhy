from dataclasses import replace
from hashlib import sha256
import json

import pytest

from pipewhy.adapters.enron import SourceFile, SourceManifest
from pipewhy.adapters.enron.reader import RECORD_SCHEMA_ID
from pipewhy.adapters.enron.source import NAMESPACE
from pipewhy.cli.bundle import load_capture
from pipewhy.execution import (
    AttemptLedger,
    ExecutionPlan,
    Partition,
    RunJournal,
    WorkerResult,
)
from pipewhy.execution import publication
from pipewhy.execution.journal import _sealed
from pipewhy.execution.store import persist_plan, persist_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore

FIELDS = [(0, "synthetic publication record")]


def prepared(tmp_path, *, scope="0", mode=Mode.MULTISET, profile=Profile.STRICT):
    source = SourceManifest(
        "a" * 40,
        3,
        tuple(
            SourceFile(
                f"data/train-{index:05d}-of-00003.parquet",
                1,
                sha256(str(index).encode()).hexdigest(),
            )
            for index in range(3)
        ),
    )
    plan = ExecutionPlan(
        NAMESPACE,
        source.revision,
        sha256(source.to_bytes()).hexdigest(),
        scope,
        1,
        FingerprintContext(RECORD_SCHEMA_ID, profile.identity, mode),
        3,
        (
            Partition("shard:0", 0, 2),
            Partition("shard:1", 2, 0),
            Partition("shard:2", 2, 1),
        ),
    )
    directory = persist_plan(tmp_path / "plans", plan)
    persist_source(directory, source.to_bytes())
    journal = RunJournal.create(tmp_path / "runs", plan)
    ledger = AttemptLedger.create(journal)
    return directory, journal, ledger


def accept(ledger, index):
    reserved = ledger.reserve(index)
    plan = ledger.journal.plan
    part = plan.partitions[index]
    profile = next(item for item in Profile if item.identity == plan.context.profile_id)
    record = encode_record(FIELDS, profile=profile)
    state = fingerprint(
        [record] * part.count,
        plan.context,
        start=part.start if plan.context.mode is Mode.ORDERED else 0,
    )
    result = WorkerResult(
        reserved.task, reserved.attempt, "COMPLETE", tuple(state.words), part.count
    )
    ledger.receive(result)
    return result


def complete(ledger):
    for index in (2, 0, 1):
        accept(ledger, index)


def inventory(store):
    return {
        str(path.relative_to(store.snapshots)): sha256(path.read_bytes()).hexdigest()
        for path in store.snapshots.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("scope", ["0", "1"])
def test_complete_partition_gate_publishes_reopenable_capture_and_replays_idempotently(
    tmp_path, mode, profile, scope
):
    directory, journal, ledger = prepared(
        tmp_path, mode=mode, profile=profile, scope=scope
    )
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    snapshot = publication.publish_execution(journal.directory, directory, store)
    assert snapshot.metadata.snapshot_id == journal.run_id
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.returned_records == snapshot.metadata.expected_records == 3
    bundle = load_capture(snapshot)
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert tuple(snapshot.arrays["c6_fingerprint_words"]) == tuple(
        fingerprint(
            [encode_record(FIELDS, profile=profile)] * 3, journal.plan.context
        ).words
    )
    assert list(snapshot.arrays["c1_artifact_id"]) == ([0, 1] if scope == "0" else [1])
    assert not snapshot.arrays["record_words"]
    before = inventory(store)
    again = publication.publish_execution(journal.directory, directory, store)
    assert again.metadata == snapshot.metadata and inventory(store) == before
    assert store.list_snapshots() == (journal.run_id,)


@pytest.mark.parametrize("failure", [False, True])
def test_missing_empty_partition_or_failed_work_never_publishes_complete(
    tmp_path, failure
):
    directory, journal, ledger = prepared(tmp_path)
    accept(ledger, 0)
    accept(ledger, 2)
    if failure:
        reserved = ledger.reserve(1)
        ledger.receive(
            WorkerResult(reserved.task, 1, "FAILED", (), 0, "ENRON_PERMISSION_DENIED")
        )
    assert journal.reconcile().accepted_records == 3
    store = LocalSnapshotStore(tmp_path / "snapshots")
    with pytest.raises(ValueError, match="incomplete"):
        publication.publish_execution(journal.directory, directory, store)
    assert (
        store.list_snapshots() == ()
        and not (journal.directory / "publication.json").exists()
    )


@pytest.mark.parametrize("phase", ["before_publication", "after_publication"])
def test_interrupted_publication_replays_frozen_intent_without_duplicate_snapshot(
    tmp_path, monkeypatch, phase
):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    publish = store.publish
    calls = []

    def interrupted(metadata, arrays):
        calls.append(None)
        if phase == "after_publication":
            publish(metadata, arrays)
        raise OSError("simulated publication interruption")

    monkeypatch.setattr(store, "publish", interrupted)
    with pytest.raises(OSError, match="interruption"):
        publication.publish_execution(journal.directory, directory, store)
    before = (journal.directory / "publication.json").read_bytes()
    monkeypatch.setattr(store, "publish", publish)
    snapshot = publication.publish_execution(journal.directory, directory, store)
    assert snapshot.metadata.coverage == "COMPLETE" and len(calls) == 1
    assert (journal.directory / "publication.json").read_bytes() == before
    assert store.list_snapshots() == (journal.run_id,)


def test_conflicting_existing_snapshot_is_never_overwritten(tmp_path):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    snapshot = publication.publish_execution(journal.directory, directory, store)
    other = LocalSnapshotStore(tmp_path / "other")
    other.publish(replace(snapshot.metadata, source_version="b" * 40), snapshot.arrays)
    before = inventory(other)
    with pytest.raises(ValueError, match="different capture"):
        publication.publish_execution(journal.directory, directory, other)
    assert inventory(other) == before


def test_existing_identity_with_same_metadata_but_different_arrays_is_rejected(
    tmp_path,
):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    snapshot = publication.publish_execution(journal.directory, directory, store)
    other = LocalSnapshotStore(tmp_path / "other")
    arrays = {**snapshot.arrays, "names_payload": b"different labels"}
    other.publish(snapshot.metadata, arrays)
    before = inventory(other)
    with pytest.raises(ValueError, match="different capture"):
        publication.publish_execution(journal.directory, directory, other)
    assert inventory(other) == before


@pytest.mark.parametrize(
    "field,value",
    [
        ("version", True),
        ("format", "other"),
        ("snapshot_id", "b" * 32),
        ("plan_id", "c" * 64),
        ("observed_at_ns", "01"),
    ],
)
def test_sealed_but_mismatched_publication_intent_is_rejected(tmp_path, field, value):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    publication.publish_execution(journal.directory, directory, store)
    path = journal.directory / "publication.json"
    intent = json.loads(publication._read(path))
    intent[field] = value
    path.write_bytes(_sealed(json.dumps(intent).encode()))
    before = inventory(store)
    with pytest.raises(ValueError):
        publication.publish_execution(journal.directory, directory, store)
    assert inventory(store) == before


def test_wrong_plan_and_late_mismatched_result_cannot_modify_published_snapshot(
    tmp_path,
):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    publication.publish_execution(journal.directory, directory, store)
    before = inventory(store)
    other = persist_plan(tmp_path / "plans", replace(journal.plan, workers=3))
    persist_source(other, publication.load_source(directory))
    with pytest.raises(ValueError, match="exact execution plan"):
        publication.publish_execution(journal.directory, other, store)
    accepted = journal.accepted()[0]
    with pytest.raises(ValueError):
        ledger.receive(
            replace(accepted, task=replace(accepted.task, source_version="b" * 40))
        )
    assert inventory(store) == before


def test_corrupt_source_or_receipt_prevents_publication(tmp_path):
    directory, journal, ledger = prepared(tmp_path)
    complete(ledger)
    store = LocalSnapshotStore(tmp_path / "snapshots")
    (directory / "source.json").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="integrity mismatch"):
        publication.publish_execution(journal.directory, directory, store)
    assert store.list_snapshots() == ()
