from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.execution import (
    AttemptLedger,
    ExecutionPlan,
    Partition,
    Reservation,
    RunJournal,
    TaskIdentity,
    WorkerResult,
    coordinator_lock,
)
from pipewhy.execution.journal import _sealed
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.records import encode_record

CONTEXT = FingerprintContext(sha256(b"attempt fixture").hexdigest())
PLAN = ExecutionPlan(
    "attempt-source",
    "v1",
    sha256(b"immutable source").hexdigest(),
    "0",
    1,
    CONTEXT,
    2,
    (Partition("range:0", 0, 1), Partition("range:1", 1, 1)),
)
RECORD = encode_record([(0, "synthetic attempt")])


def result(reservation, *, failure=None, retryable=False):
    if failure is not None:
        return WorkerResult(
            reservation.task, reservation.attempt, "FAILED", (), 0, failure, retryable
        )
    return WorkerResult(
        reservation.task,
        reservation.attempt,
        "COMPLETE",
        tuple(fingerprint([RECORD], CONTEXT).words),
        1,
    )


def test_reservations_and_accepted_results_survive_restart_without_recount(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    ledger = AttemptLedger.create(run)
    assert ledger.eligible_indices() == (0, 1)
    reservation = ledger.reserve(0)
    assert reservation.attempt == 1 and ledger.eligible_indices() == (1,)
    with pytest.raises(ValueError, match="active"):
        ledger.reserve(0)
    assert ledger.receive(result(reservation)) is True
    assert ledger.receive(result(reservation)) is False
    reopened = AttemptLedger.open(RunJournal.open(run.directory))
    assert reopened.eligible_indices() == (1,)
    assert reopened.journal.reconcile().accepted_records == 1


def test_interrupted_attempt_consumes_budget_and_old_late_results_are_rejected(
    tmp_path,
):
    run = RunJournal.create(tmp_path, PLAN)
    first = AttemptLedger.create(run).reserve(0)
    with coordinator_lock(run.directory):
        ledger = AttemptLedger.open(RunJournal.open(run.directory))
        assert ledger.recover_interrupted() == (first.task.partition_id,)
        assert ledger.recover_interrupted() == ()
        second = ledger.reserve(0)
        assert second.attempt == 2
        with pytest.raises(ValueError, match="older attempt"):
            ledger.receive(result(first))
        ledger.receive(result(second, failure="WORKER_TIMEOUT", retryable=True))
    final = AttemptLedger.open(run)
    assert final.eligible_indices() == (1,)
    with pytest.raises(ValueError, match="budget"):
        final.reserve(0)
    assert len(final.reservations()) == 2
    assert run.reconcile().state is None


def test_permanent_failure_is_not_retried_and_unreserved_results_fail(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    ledger = AttemptLedger.create(run)
    unreserved = Reservation(TaskIdentity.from_plan(PLAN, 0, run.run_id), 1, 0)
    with pytest.raises(ValueError, match="unreserved"):
        ledger.receive(result(unreserved))
    reserved = ledger.reserve(0)
    assert ledger.receive(result(reserved, failure="ENRON_PERMISSION_DENIED"))
    assert ledger.eligible_indices() == (1,)
    with pytest.raises(ValueError, match="terminal"):
        ledger.reserve(0)


def test_authority_cannot_be_created_over_external_outcomes(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    unreserved = Reservation(TaskIdentity.from_plan(PLAN, 0, run.run_id), 1, 0)
    run.accept(result(unreserved))
    with pytest.raises(ValueError, match="unreserved history"):
        AttemptLedger.create(run)


def test_deleted_reservation_is_not_treated_as_a_fresh_budget(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    ledger = AttemptLedger.create(run)
    reserved = ledger.reserve(0)
    ledger.receive(result(reserved))
    next(ledger.directory.glob("*.json")).unlink()
    with pytest.raises(ValueError, match="durable"):
        AttemptLedger.open(run)


def test_gapped_or_ineligible_attempt_history_is_rejected(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    ledger = AttemptLedger.create(run)
    second = Reservation(TaskIdentity.from_plan(PLAN, 0, run.run_id), 2, 0)
    path = ledger.directory / f"{second.task.partition_id}-2.json"
    path.write_bytes(_sealed(second.to_bytes()))
    with pytest.raises(ValueError, match="gap"):
        ledger.validate()
    first = replace(second, attempt=1)
    (ledger.directory / f"{first.task.partition_id}-1.json").write_bytes(
        _sealed(first.to_bytes())
    )
    with pytest.raises(ValueError, match="eligible prior"):
        ledger.validate()


@pytest.mark.parametrize(
    "changes",
    [
        {"attempt": True},
        {"attempt": 0},
        {"attempt": 11},
        {"reserved_at_ns": -1},
        {"task": None},
    ],
)
def test_reservation_metadata_is_exact(changes):
    reservation = Reservation(TaskIdentity.from_plan(PLAN, 0, "a" * 32), 1, 0)
    with pytest.raises(ValueError):
        replace(reservation, **changes)


def test_reservation_wire_fields_and_versions_are_strict():
    reservation = Reservation(TaskIdentity.from_plan(PLAN, 0, "a" * 32), 1, 0)
    assert Reservation.from_bytes(reservation.to_bytes()) == reservation
    document = json.loads(reservation.to_bytes())
    document["version"] = True
    with pytest.raises(ValueError, match="format/version"):
        Reservation.from_bytes(json.dumps(document).encode())
    document["extra"] = 1
    with pytest.raises(ValueError, match="field"):
        Reservation.from_bytes(json.dumps(document).encode())


@pytest.mark.parametrize("mutation", ["name", "task", "budget"])
def test_reservation_cannot_change_assignment(tmp_path, mutation):
    run = RunJournal.create(tmp_path, PLAN)
    ledger = AttemptLedger.create(run)
    reservation = ledger.reserve(0)
    path = next(ledger.directory.glob("*.json"))
    path.unlink()
    if mutation == "name":
        path = ledger.directory / "incorrect.json"
    elif mutation == "task":
        reservation = replace(
            reservation, task=replace(reservation.task, source_version="other")
        )
    else:
        reservation = replace(reservation, attempt=3)
    path.write_bytes(_sealed(reservation.to_bytes()))
    with pytest.raises(ValueError, match="assigned plan/run"):
        ledger.validate()


def test_missing_ledger_or_directory_symlink_is_not_initialized(tmp_path, monkeypatch):
    run = RunJournal.create(tmp_path, PLAN)
    with pytest.raises(ValueError, match="missing"):
        AttemptLedger.open(run)
    ledger = AttemptLedger.create(run)
    monkeypatch.setattr(Path, "is_symlink", lambda path: path == ledger.directory)
    with pytest.raises(ValueError, match="owned directory"):
        ledger.validate()


def test_unfinished_temp_reservation_does_not_consume_a_slot(tmp_path):
    ledger = AttemptLedger.create(RunJournal.create(tmp_path, PLAN))
    (ledger.directory / ".execution-incomplete.partial").write_bytes(b"unfinished")
    assert ledger.reservations() == () and ledger.eligible_indices() == (0, 1)
