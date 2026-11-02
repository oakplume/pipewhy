from concurrent.futures import Future
from concurrent.futures.process import BrokenProcessPool
from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.execution import (
    AttemptLedger,
    ExecutionPlan,
    Partition,
    RunJournal,
    TaskIdentity,
    WorkerResult,
)
from pipewhy.execution import coordinator
from pipewhy.execution.store import persist_plan, persist_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.records import encode_record

CONTEXT = FingerprintContext(sha256(b"supervisor test field").hexdigest())
RECORD = encode_record([(0, "synthetic supervisor")])
SOURCE = b"synthetic immutable source"
PLAN = ExecutionPlan(
    "supervisor-test",
    "v1",
    sha256(SOURCE).hexdigest(),
    "0",
    1,
    CONTEXT,
    3,
    (Partition("part:0", 0, 2), Partition("part:1", 2, 0), Partition("part:2", 2, 1)),
    workers=2,
)


def prepare(tmp_path, **changes):
    plan = replace(PLAN, **changes)
    directory = persist_plan(tmp_path / "plans", plan)
    persist_source(directory, SOURCE)
    return directory, plan


def completed(directory, cache, run_id, index, *, attempt=1):
    plan = coordinator.load_plan(directory)
    part = plan.partitions[index]
    state = fingerprint(
        [RECORD] * part.count,
        plan.context,
        start=part.start if plan.context.mode is Mode.ORDERED else 0,
    )
    return WorkerResult(
        TaskIdentity.from_plan(plan, index, run_id),
        attempt,
        "COMPLETE",
        tuple(state.words),
        part.count,
    )


class ImmediatePool:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []
        self.killed = 0
        self.closed = 0

    def submit(self, worker, *args, **kwargs):
        self.calls.append((args[3], kwargs["attempt"]))
        future = Future()
        try:
            result = self.handler(worker, *args, **kwargs)
        except Exception as error:
            future.set_exception(error)
        else:
            if result is not None:
                future.set_result(result)
        return future

    def kill_workers(self):
        self.killed += 1

    def shutdown(self, *, wait, cancel_futures):
        assert wait is True and cancel_futures is True
        self.closed += 1


def use_pool(monkeypatch, handler):
    pools = []

    def factory(workers):
        assert workers == 2
        pool = ImmediatePool(handler)
        pools.append(pool)
        return pool

    monkeypatch.setattr(coordinator, "_pool", factory)
    return pools


@pytest.mark.parametrize("mode", list(Mode))
def test_dispatch_matches_independent_reference_and_resume_skips_accepted(
    tmp_path, monkeypatch, mode
):
    directory, plan = prepare(tmp_path, context=replace(CONTEXT, mode=mode))
    pools = use_pool(
        monkeypatch, lambda worker, *args, **kwargs: worker(*args, **kwargs)
    )
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    assert outcome.report.complete
    assert outcome.report.state == fingerprint([RECORD] * 3, plan.context)
    assert pools[0].calls == [(0, 1), (1, 1), (2, 1)]
    again = coordinator.resume_execution(
        outcome.directory, directory, tmp_path / "cache", worker=completed
    )
    assert again.report == outcome.report and len(pools) == 1


def test_retryable_failure_has_finite_attempts_and_permanent_failure_stops(
    tmp_path, monkeypatch
):
    directory, plan = prepare(tmp_path)

    def handler(worker, directory, cache, run_id, index, *, attempt):
        if index == 0:
            return WorkerResult(
                TaskIdentity.from_plan(plan, index, run_id),
                attempt,
                "FAILED",
                (),
                0,
                "TRANSPORT_UNAVAILABLE",
                True,
            )
        if index == 1:
            return WorkerResult(
                TaskIdentity.from_plan(plan, index, run_id),
                attempt,
                "FAILED",
                (),
                0,
                "ENRON_PERMISSION_DENIED",
            )
        return worker(directory, cache, run_id, index, attempt=attempt)

    pools = use_pool(monkeypatch, handler)
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    assert not outcome.report.complete and outcome.report.state is None
    assert [call for pool in pools for call in pool.calls] == [
        (0, 1),
        (1, 1),
        (2, 1),
        (0, 2),
    ]
    assert (
        len(AttemptLedger.open(RunJournal.open(outcome.directory)).reservations()) == 4
    )


@pytest.mark.parametrize(
    "fault", ["exception", "wrong_type", "wrong_attempt", "wrong_task", "invalid_state"]
)
def test_process_boundary_rejects_failed_or_untrusted_result_without_retry(
    tmp_path, monkeypatch, fault
):
    directory, _ = prepare(tmp_path)

    def handler(worker, *args, **kwargs):
        if fault == "exception":
            raise RuntimeError("private source value must not persist")
        result = worker(*args, **kwargs)
        if fault == "wrong_type":
            return "untrusted"
        if fault == "wrong_attempt":
            return replace(result, attempt=2)
        if fault == "wrong_task":
            return replace(result, task=replace(result.task, source_version="other"))
        return replace(result, records_seen=result.records_seen + 1)

    pools = use_pool(monkeypatch, handler)
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    journal = RunJournal.open(outcome.directory)
    assert not outcome.report.complete and not journal.accepted()
    assert len(pools) == 1 and len(journal.failures()) == 3
    for path in (journal.directory / "failures").iterdir():
        assert b"private source value" not in path.read_bytes()


def test_dead_worker_pool_is_recreated_with_persisted_retry_budget(
    tmp_path, monkeypatch
):
    directory, _ = prepare(tmp_path)

    def handler(worker, *args, **kwargs):
        if kwargs["attempt"] == 1:
            raise BrokenProcessPool("dead child")
        return worker(*args, **kwargs)

    pools = use_pool(monkeypatch, handler)
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    assert outcome.report.complete
    assert any(pool.killed for pool in pools)
    ledger = AttemptLedger.open(RunJournal.open(outcome.directory))
    assert all(item.attempt <= 2 for item in ledger.reservations())
    assert len(ledger.journal.failures()) == 3


def test_deadline_kills_pool_and_exhausts_budget_without_accepting_late_results(
    tmp_path, monkeypatch
):
    directory, _ = prepare(tmp_path, timeout_ms=1)
    pools = use_pool(monkeypatch, lambda *args, **kwargs: None)
    ticks = iter(range(0, 100000000, 2000000))
    monkeypatch.setattr(coordinator, "monotonic_ns", lambda: next(ticks))
    monkeypatch.setattr(coordinator, "wait", lambda *args, **kwargs: (set(), set()))
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    assert not outcome.report.complete and outcome.report.accepted_records == 0
    journal = RunJournal.open(outcome.directory)
    assert len(journal.failures()) == 6 and all(pool.killed for pool in pools)
    assert {failure.reason for failure in journal.failures()} == {"WORKER_TIMEOUT"}


def test_resume_rejects_other_policy_and_corrupt_source_before_dispatch(
    tmp_path, monkeypatch
):
    directory, plan = prepare(tmp_path)
    journal = RunJournal.create(tmp_path / "runs", plan)
    AttemptLedger.create(journal)
    other, _ = prepare(tmp_path, workers=3)
    monkeypatch.setattr(
        coordinator, "_pool", lambda *args: pytest.fail("must not dispatch")
    )
    with pytest.raises(ValueError, match="exact persisted"):
        coordinator.resume_execution(
            journal.directory, other, tmp_path / "cache", worker=completed
        )
    (directory / "source.json").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="integrity mismatch"):
        coordinator.resume_execution(
            journal.directory, directory, tmp_path / "cache", worker=completed
        )


def test_spawned_pool_executes_without_inheriting_the_parent_runtime():
    with coordinator._pool(1) as pool:
        assert pool.submit(pow, 7, 3).result(timeout=30) == 343


def test_pool_that_breaks_during_submission_consumes_only_reserved_attempts(
    tmp_path, monkeypatch
):
    directory, _ = prepare(tmp_path, max_attempts=1)

    class DeadSubmitPool(ImmediatePool):
        def submit(self, worker, *args, **kwargs):
            if len(self.calls) == 1:
                raise BrokenProcessPool("dead before submission")
            return super().submit(worker, *args, **kwargs)

    pools = []

    def factory(workers):
        pool = DeadSubmitPool(lambda *args, **kwargs: None)
        pools.append(pool)
        return pool

    monkeypatch.setattr(coordinator, "_pool", factory)
    monkeypatch.setattr(coordinator, "wait", lambda *args, **kwargs: (set(), set()))
    ticks = iter(range(0, 10000000000, 1000000))
    monkeypatch.setattr(coordinator, "monotonic_ns", lambda: next(ticks))
    # The second round's single remaining partition times out immediately.
    directory, _ = prepare(tmp_path, max_attempts=1, timeout_ms=1)
    outcome = coordinator.execute_run(
        directory, tmp_path / "cache", tmp_path / "runs", worker=completed
    )
    journal = RunJournal.open(outcome.directory)
    assert len(journal.failures()) == 3 and not outcome.report.complete
    assert all(pool.killed for pool in pools)


def test_receipt_storage_failure_propagates_and_kills_other_workers(
    tmp_path, monkeypatch
):
    directory, _ = prepare(tmp_path)
    pools = use_pool(
        monkeypatch, lambda worker, *args, **kwargs: worker(*args, **kwargs)
    )

    def unavailable(self, result):
        raise OSError("receipt filesystem unavailable")

    monkeypatch.setattr(AttemptLedger, "receive", unavailable)
    with pytest.raises(OSError, match="filesystem unavailable"):
        coordinator.execute_run(
            directory, tmp_path / "cache", tmp_path / "runs", worker=completed
        )
    assert pools[0].killed == 1
