"""Publish only complete, source-consistent local execution runs as C5 captures."""

from array import array
from collections.abc import Buffer
from pathlib import Path
from time import time_ns
from typing import NamedTuple

from pipewhy.adapters.enron import EnronAdapter, PinnedSource, SourceManifest
from pipewhy.snapshots.capture import capture_arrays
from pipewhy.compare.observations import BYTE_COLUMNS, ROW_COLUMNS
from pipewhy.execution.attempts import AttemptLedger
from pipewhy.execution.journal import RunJournal, _read, _sealed
from pipewhy.execution.locks import coordinator_lock
from pipewhy.execution.store import _publish_document, load_plan, load_source
from pipewhy.execution.enron import _validate_source
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json
from pipewhy.snapshots.arrays import uint64_text
from pipewhy.snapshots.store import Snapshot


class _Publication(NamedTuple):
    metadata: SnapshotMetadata
    arrays: dict[str, Buffer]


def _snapshot(
    journal: RunJournal,
    source: SourceManifest,
    state: FingerprintState,
    observed_at_ns: int,
    profile: Profile,
) -> _Publication:
    plan = journal.plan
    adapter = EnronAdapter(PinnedSource(journal.directory, source))
    discovery = adapter.discover(int(plan.scope))
    lineage = adapter.lineage(int(plan.scope))
    artifacts = {
        name: array("B" if name == "kind_id" else "Q")
        for name in ("artifact_id", "parent_id", "kind_id", "name_id")
    }
    observations = {
        name: array("B" if name in BYTE_COLUMNS else "Q") for name in ROW_COLUMNS
    }
    observations["fingerprint_words"] = array("Q")
    for batch in discovery.batches:
        for name, values in batch.items():
            artifacts[name].extend(values)
        for row, artifact in enumerate(batch["artifact_id"]):
            level = batch["kind_id"][row]
            payload = state.words if level else array("Q")
            values = (
                artifact,
                batch["parent_id"][row],
                level,
                100 + artifact if level else NULL_ID,
                observed_at_ns if level else 0,
                int(bool(level)),
                int(bool(level)),
                len(observations["fingerprint_words"]),
                len(payload),
            )
            for name, value in zip(ROW_COLUMNS, values, strict=True):
                observations[name].append(value)
            observations["fingerprint_words"].extend(payload)
    metadata = SnapshotMetadata(
        journal.run_id,
        plan.source_namespace,
        plan.source_version,
        adapter.capabilities().consistency,
        plan.scope,
        journal.created_at_ns,
        observed_at_ns,
        plan.context,
        "dataset",
        "COMPLETE",
        plan.expected_records,
        state.count,
    )
    arrays = capture_arrays(
        artifacts=artifacts,
        observations=observations,
        records={
            name: array("Q") for name in ("artifact_id", "words", "offsets", "lengths")
        },
        discovery=discovery,
        lineage=lineage,
        backend=plan.backend,
        profile=profile,
        source_manifest=source,
    )
    return _Publication(metadata, arrays)


def publish_execution(
    run_directory: str | Path, plan_directory: str | Path, store: LocalSnapshotStore
) -> Snapshot:
    """Replay a durable publication intent without replacing an existing snapshot.

    All partitions, including empty shards, must have accepted current-attempt
    results. The run ID is the snapshot ID, making publication restart-idempotent.
    Source values are not retained and source files are not reread at publication.
    """
    with coordinator_lock(run_directory):
        journal = RunJournal.open(run_directory)
        if load_plan(plan_directory) != journal.plan:
            raise ValueError("Publication requires the exact execution plan")
        source = SourceManifest.from_bytes(load_source(plan_directory))
        profile = _validate_source(journal.plan, source)
        ledger = AttemptLedger.open(journal)
        report = ledger.journal.reconcile()
        if not report.complete or report.state is None:
            raise ValueError("Cannot publish an incomplete execution run")
        target = journal.directory / "publication.json"
        if target.exists() or target.is_symlink():
            intent = decode_json(_read(target))
            _fields(
                intent,
                {"format", "version", "snapshot_id", "plan_id", "observed_at_ns"},
                "execution publication",
            )
            observed_at_ns = uint64_text(intent["observed_at_ns"])
            expected = _snapshot(journal, source, report.state, observed_at_ns, profile)
            if type(intent["version"]) is not int or intent != _intent(
                expected, journal
            ):
                raise ValueError("Publication intent differs from the reconciled run")
        else:
            # A resumed run has no cross-process monotonic clock. Preserve a
            # nonnegative metadata interval; benchmarks measure elapsed time separately.
            expected = _snapshot(
                journal,
                source,
                report.state,
                max(journal.created_at_ns, time_ns()),
                profile,
            )
            _publish_document(
                journal.directory,
                "publication.json",
                _sealed(canonical_json(_intent(expected, journal))),
            )
        final = store.snapshots / journal.run_id
        if not final.exists() and not final.is_symlink():
            return store.publish(expected.metadata, expected.arrays)
        existing = store.open(journal.run_id)
        if (
            existing.metadata != expected.metadata
            or set(existing.arrays) != set(expected.arrays)
            or any(
                bytes(existing.arrays[name]) != bytes(memoryview(expected.arrays[name]))
                for name in existing.arrays
            )
        ):
            raise ValueError(
                "Snapshot identity is already bound to different capture content"
            )
        return existing


def _intent(snapshot: _Publication, journal: RunJournal):
    return {
        "format": "pipewhy.execution-publication",
        "version": 1,
        "snapshot_id": snapshot.metadata.snapshot_id,
        "plan_id": journal.plan.identity,
        "observed_at_ns": str(snapshot.metadata.finished_at_ns),
    }
