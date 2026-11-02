from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.execution import (
    ExecutionPlan,
    Partition,
    RunJournal,
    TaskIdentity,
    WorkerResult,
)
from pipewhy.execution import journal as records
from pipewhy.execution.plan import MAX_PLAN_BYTES
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.records import encode_record

CONTEXT = FingerprintContext(sha256(b"journal independent field0").hexdigest())
PLAN = ExecutionPlan(
    "journal-source",
    "v1",
    sha256(b"source").hexdigest(),
    "0",
    1,
    CONTEXT,
    3,
    (Partition("part:0", 0, 2), Partition("part:1", 2, 0), Partition("part:2", 2, 1)),
)
RECORD = encode_record([(0, "synthetic journal value")])


def completed(run, index, *, attempt=1):
    part = run.plan.partitions[index]
    state = fingerprint(
        [RECORD] * part.count,
        run.plan.context,
        start=part.start if run.plan.context.mode is Mode.ORDERED else 0,
    )
    return WorkerResult(
        TaskIdentity.from_plan(run.plan, index, run.run_id),
        attempt,
        "COMPLETE",
        tuple(state.words),
        part.count,
    )


def failed(run, index, *, attempt=1, reason="ENRON_PERMISSION_DENIED", retryable=False):
    return WorkerResult(
        TaskIdentity.from_plan(run.plan, index, run.run_id),
        attempt,
        "FAILED",
        (),
        0,
        reason,
        retryable,
    )


@pytest.mark.parametrize("mode", list(Mode))
def test_out_of_order_idempotent_receipt_matches_reference(tmp_path, mode):
    run = RunJournal.create(
        tmp_path, replace(PLAN, context=replace(CONTEXT, mode=mode))
    )
    for index in (2, 1, 0):
        result = completed(run, index)
        assert run.accept(result) is True
        assert run.accept(result) is False
    reopened = RunJournal.open(run.directory)
    result = reopened.reconcile()
    assert result.complete and result.state == fingerprint(
        [RECORD] * 3, run.plan.context
    )
    assert result.accepted_records == result.expected_records == 3
    assert not result.failed_partitions and not result.missing_partitions
    assert len(reopened.accepted()) == 3


def test_missing_zero_row_partition_prevents_complete_even_when_counts_match(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    for index in (0, 2):
        run.accept(completed(run, index))
    result = run.reconcile()
    assert result.accepted_records == result.expected_records == 3
    assert result.state is None and not result.complete
    assert result.missing_partitions == (PLAN.partition_identity(1),)


def test_failed_and_missing_work_are_explicit(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    run.accept(completed(run, 0))
    result = failed(run, 2)
    assert run.record_failure(result) is True
    assert run.record_failure(result) is False
    report = run.reconcile()
    assert report.state is None and report.accepted_records == 2
    assert report.failed_partitions == (PLAN.partition_identity(2),)
    assert report.missing_partitions == (PLAN.partition_identity(1),)
    with pytest.raises(ValueError, match="cannot contribute"):
        run.accept(result)
    with pytest.raises(ValueError, match="failed worker"):
        run.record_failure(completed(run, 1))


def test_conflicting_duplicate_and_late_failure_do_not_change_accepted_state(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    original = completed(run, 0)
    run.accept(original)
    changed = replace(
        original, state_words=(*original.state_words[:-1], original.state_words[-1] ^ 1)
    )
    with pytest.raises(ValueError, match="Conflicting"):
        run.accept(changed)
    with pytest.raises(ValueError, match="Late failures"):
        run.record_failure(failed(run, 0))
    assert run.accepted() == (original,)


def test_permanent_and_superseded_attempts_cannot_contribute(tmp_path):
    run = RunJournal.create(tmp_path / "permanent", PLAN)
    run.record_failure(failed(run, 0))
    with pytest.raises(ValueError, match="permanent"):
        run.accept(completed(run, 0, attempt=2))
    retry = RunJournal.create(tmp_path / "retry", PLAN)
    retry.record_failure(failed(retry, 0, reason="WORKER_TIMEOUT", retryable=True))
    with pytest.raises(ValueError, match="superseding"):
        retry.accept(completed(retry, 0))
    assert retry.accept(completed(retry, 0, attempt=2))
    assert retry.reconcile().accepted_records == 2


def test_state_word_corruption_is_detected_even_if_c3_shape_is_valid(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    run.accept(completed(run, 0))
    path = next((run.directory / "accepted").glob("*.json"))
    document = json.loads(path.read_bytes())
    document["payload"]["state_words"][-1] = str(
        int(document["payload"]["state_words"][-1]) ^ 1
    )
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="checksum"):
        run.reconcile()


def test_interrupted_temp_and_wrong_run_never_count(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    (run.directory / "accepted" / ".execution-interrupted.partial").write_bytes(
        b"unfinished"
    )
    assert len(run.reconcile().missing_partitions) == 3
    other = RunJournal.create(tmp_path, PLAN)
    with pytest.raises(ValueError, match="assigned run"):
        other.accept(completed(run, 0))
    path = other.directory / "accepted" / "unexpected.json"
    path.write_bytes(records._sealed(completed(other, 0).to_bytes()))
    with pytest.raises(ValueError, match="filename"):
        other.reconcile()


def test_create_never_silently_reinitializes_existing_run(tmp_path):
    run = RunJournal.create(tmp_path, PLAN, run_id="a" * 32)
    with pytest.raises(FileExistsError):
        RunJournal.create(tmp_path, PLAN, run_id=run.run_id)
    assert RunJournal.open(run.directory) == run


def test_conflicting_history_cannot_hide_behind_complete_receipt(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    run.accept(completed(run, 0))
    result = failed(run, 0)
    (run.directory / "failures" / (result.task.partition_id + "-1.json")).write_bytes(
        records._sealed(result.to_bytes())
    )
    with pytest.raises(ValueError, match="conflict"):
        run.reconcile()


@pytest.mark.parametrize(
    "mutation", ["version", "plan-id", "run-id", "created", "extra"]
)
def test_run_header_cannot_change_identity_or_fields(tmp_path, mutation):
    run = RunJournal.create(tmp_path, PLAN)
    path = run.directory / "run.json"
    document = json.loads(records._read(path))
    if mutation == "version":
        document["version"] = True
    elif mutation == "plan-id":
        document["plan_id"] = "f" * 64
    elif mutation == "run-id":
        document["run_id"] = "b" * 32
    elif mutation == "created":
        document["created_at_ns"] = "01"
    else:
        document["extra"] = 1
    path.write_bytes(records._sealed(json.dumps(document).encode()))
    with pytest.raises(ValueError):
        RunJournal.open(run.directory)


def test_document_limits_and_unsafe_paths_are_rejected(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="metadata limit"):
        records._sealed(json.dumps("x" * MAX_PLAN_BYTES).encode())
    path = tmp_path / "document"
    path.write_bytes(b" " * (MAX_PLAN_BYTES + 1))
    with pytest.raises(ValueError, match="metadata limit"):
        records._read(path)
    path.unlink()
    path.mkdir()
    with pytest.raises(ValueError, match="regular files"):
        records._read(path)
    run = RunJournal.create(tmp_path / "runs", PLAN)
    monkeypatch.setattr(Path, "is_symlink", lambda item: item == run.directory)
    with pytest.raises(ValueError, match="symlink"):
        RunJournal.open(run.directory)
