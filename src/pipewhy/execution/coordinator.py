"""Bounded spawned-process dispatch over durable reservations and receipts."""

from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from multiprocessing import get_context
from pathlib import Path
from time import monotonic_ns
from typing import Protocol

from pipewhy.execution.attempts import AttemptLedger, Reservation
from pipewhy.execution.journal import Reconciliation, RunJournal
from pipewhy.execution.locks import coordinator_lock
from pipewhy.execution.results import WorkerResult
from pipewhy.execution.store import load_plan, load_source
from pipewhy.execution.worker import execute_partition


class PartitionWorker(Protocol):
    def __call__(
        self,
        directory: str | Path,
        cache: str | Path,
        run_id: str,
        index: int,
        *,
        attempt: int = 1,
    ) -> WorkerResult: ...


@dataclass(frozen=True)
class ExecutionOutcome:
    directory: Path
    report: Reconciliation


def _pool(workers: int) -> ProcessPoolExecutor:
    return ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn"))


def _failure(reservation: Reservation, reason: str, retryable: bool) -> WorkerResult:
    return WorkerResult(
        reservation.task, reservation.attempt, "FAILED", (), 0, reason, retryable
    )


def _receive(
    future: Future[WorkerResult], reservation: Reservation, ledger: AttemptLedger
) -> bool:
    try:
        result = future.result()
    except BrokenProcessPool:
        ledger.receive(_failure(reservation, "WORKER_LOST", True))
        return True
    except Exception:
        # The process boundary reports failure without persisting source values.
        ledger.receive(_failure(reservation, "WORKER_PROCESSING_FAILED", False))
        return False
    try:
        if (
            type(result) is not WorkerResult
            or result.task != reservation.task
            or result.attempt != reservation.attempt
        ):
            raise ValueError("Worker result differs from the dispatched reservation")
        result.validate(ledger.journal.plan, ledger.journal.run_id)
    except ValueError, TypeError:
        ledger.receive(_failure(reservation, "WORKER_RESULT_INVALID", False))
    else:
        ledger.receive(result)
    return False


def _round(
    directory: Path, cache: Path, ledger: AttemptLedger, worker: PartitionWorker
) -> None:
    eligible = iter(ledger.eligible_indices())
    workers = min(ledger.journal.plan.workers, len(ledger.journal.plan.partitions))
    pool = _pool(workers)
    pending: dict[Future[WorkerResult], tuple[Reservation, int]] = {}
    exhausted = False
    broken = False
    try:
        while True:
            while not exhausted and len(pending) < workers:
                index = next(eligible, None)
                if index is None:
                    exhausted = True
                    break
                reservation = ledger.reserve(index)
                try:
                    future = pool.submit(
                        worker,
                        directory,
                        cache,
                        ledger.journal.run_id,
                        index,
                        attempt=reservation.attempt,
                    )
                except BrokenProcessPool:
                    ledger.receive(_failure(reservation, "WORKER_LOST", True))
                    broken = True
                    break
                pending[future] = (
                    reservation,
                    monotonic_ns() + ledger.journal.plan.timeout_ms * 1000000,
                )
            if broken or not pending:
                break
            timeout = (
                max(
                    0,
                    min(deadline for _, deadline in pending.values()) - monotonic_ns(),
                )
                / 1000000000
            )
            done, _ = wait(tuple(pending), timeout=timeout, return_when=FIRST_COMPLETED)
            now = monotonic_ns()
            overdue = any(deadline <= now for _, deadline in pending.values())
            for future in done:
                reservation, deadline = pending[future]
                if deadline > now:
                    pending.pop(future)
                    broken = _receive(future, reservation, ledger) or broken
            if broken or overdue:
                pool.kill_workers()
                for future, (reservation, deadline) in pending.items():
                    ledger.receive(
                        _failure(
                            reservation,
                            "WORKER_TIMEOUT" if deadline <= now else "WORKER_LOST",
                            True,
                        )
                    )
                pending.clear()
                return
        if broken:
            pool.kill_workers()
            for reservation, _ in pending.values():
                ledger.receive(_failure(reservation, "WORKER_LOST", True))
            pending.clear()
    finally:
        if pending:
            pool.kill_workers()
        else:
            pool.shutdown(wait=True, cancel_futures=True)


def resume_execution(
    run_directory: str | Path,
    plan_directory: str | Path,
    cache: str | Path,
    *,
    worker: PartitionWorker = execute_partition,
) -> ExecutionOutcome:
    """Resume one run under its OS lock; accepted results and retry counts survive."""
    directory, cache = Path(plan_directory), Path(cache)
    with coordinator_lock(run_directory):
        journal = RunJournal.open(run_directory)
        if load_plan(directory) != journal.plan:
            raise ValueError("Resume requires the exact persisted execution plan")
        load_source(directory)
        ledger = AttemptLedger.open(journal)
        ledger.recover_interrupted()
        while ledger.eligible_indices():
            _round(directory, cache, ledger, worker)
        return ExecutionOutcome(journal.directory, journal.reconcile())


def execute_run(
    plan_directory: str | Path,
    cache: str | Path,
    root: str | Path,
    *,
    worker: PartitionWorker = execute_partition,
) -> ExecutionOutcome:
    """Create an explicit new run; this API never replaces a prior run's history."""
    plan = load_plan(plan_directory)
    load_source(plan_directory)
    journal = RunJournal.create(root, plan)
    AttemptLedger.create(journal)
    return resume_execution(journal.directory, plan_directory, cache, worker=worker)
