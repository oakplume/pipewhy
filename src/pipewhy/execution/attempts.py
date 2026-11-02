"""Persisted attempt authority; restarts cannot reset retry identity or budget."""

from dataclasses import asdict, dataclass
from pathlib import Path
from time import time_ns

from pipewhy.execution.journal import RunJournal, _read, _sealed
from pipewhy.execution.plan import _stored_uint, _uint
from pipewhy.execution.results import TaskIdentity, WorkerResult
from pipewhy.execution.store import _publish_document
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json


@dataclass(frozen=True)
class Reservation:
    task: TaskIdentity
    attempt: int
    reserved_at_ns: int

    def __post_init__(self):
        if type(self.task) is not TaskIdentity:
            raise ValueError("Reservation requires a worker task identity")
        _uint(self.attempt, "reserved attempt")
        _uint(self.reserved_at_ns, "reservation time")
        if not 1 <= self.attempt <= 10:
            raise ValueError("Reserved attempt must be from 1 through 10")

    def to_bytes(self) -> bytes:
        return canonical_json(
            {
                "format": "pipewhy.execution-attempt",
                "version": 1,
                "task": asdict(self.task),
                "attempt": str(self.attempt),
                "reserved_at_ns": str(self.reserved_at_ns),
            }
        )

    @classmethod
    def from_bytes(cls, payload: bytes) -> Reservation:
        document = decode_json(payload)
        _fields(
            document,
            {"format", "version", "task", "attempt", "reserved_at_ns"},
            "attempt reservation",
        )
        if (
            document["format"] != "pipewhy.execution-attempt"
            or type(document["version"]) is not int
            or document["version"] != 1
        ):
            raise ValueError("Unsupported attempt reservation format/version")
        return cls(
            TaskIdentity.from_dict(document["task"]),
            _stored_uint(document["attempt"]),
            _stored_uint(document["reserved_at_ns"]),
        )


@dataclass(frozen=True)
class AttemptLedger:
    journal: RunJournal

    @property
    def directory(self) -> Path:
        return self.journal.directory / "attempts"

    @classmethod
    def create(cls, journal: RunJournal) -> AttemptLedger:
        journal.reconcile()
        if journal.accepted() or journal.failures():
            raise ValueError("Cannot create attempt authority over unreserved history")
        ledger = cls(journal)
        ledger.directory.mkdir(exist_ok=False)
        return ledger

    @classmethod
    def open(cls, journal: RunJournal) -> AttemptLedger:
        ledger = cls(journal)
        ledger.validate()
        return ledger

    def reservations(self) -> tuple[Reservation, ...]:
        self.journal._check()
        if self.directory.is_symlink() or not self.directory.is_dir():
            raise ValueError("Attempt ledger is missing or not an owned directory")
        plan = self.journal.plan
        indices = {
            plan.partition_identity(index): index
            for index in range(len(plan.partitions))
        }
        values = []
        for path in sorted(self.directory.iterdir()):
            if (
                path.name.startswith(".execution-")
                and path.name.endswith(".partial")
                and path.is_file()
                and not path.is_symlink()
            ):
                continue
            reservation = Reservation.from_bytes(_read(path))
            identifier = reservation.task.partition_id
            if (
                identifier not in indices
                or reservation.task
                != TaskIdentity.from_plan(
                    plan, indices[identifier], self.journal.run_id
                )
                or reservation.attempt > plan.max_attempts
                or path.name != f"{identifier}-{reservation.attempt}.json"
            ):
                raise ValueError(
                    "Attempt reservation differs from the assigned plan/run"
                )
            values.append(reservation)
        return tuple(values)

    def validate(self) -> None:
        reservations = self.reservations()
        known = {(item.task.partition_id, item.attempt): item for item in reservations}
        complete = {item.task.partition_id: item for item in self.journal.accepted()}
        failures = {
            (item.task.partition_id, item.attempt): item
            for item in self.journal.failures()
        }
        for result in (*complete.values(), *failures.values()):
            if (result.task.partition_id, result.attempt) not in known:
                raise ValueError("Worker outcome lacks a durable attempt reservation")
        for index in range(len(self.journal.plan.partitions)):
            identifier = self.journal.plan.partition_identity(index)
            sequence = sorted(
                item.attempt
                for item in reservations
                if item.task.partition_id == identifier
            )
            if sequence != list(range(1, len(sequence) + 1)):
                raise ValueError("Attempt reservation history has a gap")
            for previous in sequence[:-1]:
                result = failures.get((identifier, previous))
                if result is None or not result.retryable:
                    raise ValueError("Later attempt lacks an eligible prior failure")
            if identifier in complete and complete[identifier].attempt != sequence[-1]:
                raise ValueError("Accepted result is superseded by attempt history")
        self.journal.reconcile()

    def eligible_indices(self) -> tuple[int, ...]:
        self.validate()
        reservations = self.reservations()
        complete = {item.task.partition_id for item in self.journal.accepted()}
        failures = {
            (item.task.partition_id, item.attempt): item
            for item in self.journal.failures()
        }
        eligible = []
        for index in range(len(self.journal.plan.partitions)):
            identifier = self.journal.plan.partition_identity(index)
            if identifier in complete:
                continue
            previous = [
                item for item in reservations if item.task.partition_id == identifier
            ]
            if not previous:
                eligible.append(index)
            else:
                latest = max(item.attempt for item in previous)
                failure = failures.get((identifier, latest))
                if (
                    failure is not None
                    and failure.retryable
                    and latest < self.journal.plan.max_attempts
                ):
                    eligible.append(index)
        return tuple(eligible)

    def reserve(self, index: int) -> Reservation:
        if type(index) is not int or index not in self.eligible_indices():
            raise ValueError(
                "Partition is active, complete, terminal or outside its retry budget"
            )
        identifier = self.journal.plan.partition_identity(index)
        attempt = 1 + sum(
            item.task.partition_id == identifier for item in self.reservations()
        )
        result = Reservation(
            TaskIdentity.from_plan(self.journal.plan, index, self.journal.run_id),
            attempt,
            time_ns(),
        )
        _publish_document(
            self.directory, f"{identifier}-{attempt}.json", _sealed(result.to_bytes())
        )
        return result

    def receive(self, result: WorkerResult) -> bool:
        self.validate()
        result.validate(self.journal.plan, self.journal.run_id)
        reservations = [
            item
            for item in self.reservations()
            if item.task.partition_id == result.task.partition_id
        ]
        if not reservations or result.attempt != max(
            item.attempt for item in reservations
        ):
            raise ValueError("Worker result is unreserved or from an older attempt")
        return (
            self.journal.accept(result)
            if result.status == "COMPLETE"
            else self.journal.record_failure(result)
        )

    def recover_interrupted(self) -> tuple[str, ...]:
        """Call only under the coordinator lock after the prior owner has stopped."""
        self.validate()
        complete = {item.task.partition_id for item in self.journal.accepted()}
        failures = {
            (item.task.partition_id, item.attempt) for item in self.journal.failures()
        }
        recovered = []
        for item in self.reservations():
            if (
                item.task.partition_id not in complete
                and (item.task.partition_id, item.attempt) not in failures
            ):
                self.journal.record_failure(
                    WorkerResult(
                        item.task, item.attempt, "FAILED", (), 0, "WORKER_LOST", True
                    )
                )
                recovered.append(item.task.partition_id)
        return tuple(recovered)
