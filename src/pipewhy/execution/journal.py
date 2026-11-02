"""Checksummed, idempotent result receipt and complete-inventory reconciliation."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import stat
from time import time_ns
from uuid import uuid4

from pipewhy.execution.plan import ExecutionPlan, MAX_PLAN_BYTES, _stored_uint
from pipewhy.execution.results import WorkerResult
from pipewhy.execution.store import _publish_document
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json, snapshot_id


def _sealed(payload: bytes) -> bytes:
    content = canonical_json(decode_json(payload))
    result = canonical_json(
        {
            "format": "pipewhy.execution-envelope",
            "version": 1,
            "payload": decode_json(content),
            "sha256": sha256(content).hexdigest(),
        }
    )
    if len(result) > MAX_PLAN_BYTES:
        raise ValueError("Execution journal document exceeds the metadata limit")
    return result


def _read(path: Path) -> bytes:
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("Execution journal entries must be regular files")
    with path.open("rb") as source:
        payload = source.read(MAX_PLAN_BYTES + 1)
    if len(payload) > MAX_PLAN_BYTES:
        raise ValueError("Execution journal document exceeds the metadata limit")
    document = decode_json(payload)
    _fields(document, {"format", "version", "payload", "sha256"}, "execution envelope")
    if (
        document["format"] != "pipewhy.execution-envelope"
        or type(document["version"]) is not int
        or document["version"] != 1
    ):
        raise ValueError("Unsupported execution envelope format/version")
    content = canonical_json(document["payload"])
    if document["sha256"] != sha256(content).hexdigest():
        raise ValueError("Execution journal checksum mismatch")
    return content


@dataclass(frozen=True)
class Reconciliation:
    run_id: str
    plan_id: str
    expected_records: int
    accepted_records: int
    complete_partitions: tuple[str, ...]
    failed_partitions: tuple[str, ...]
    missing_partitions: tuple[str, ...]
    state: FingerprintState | None

    @property
    def complete(self) -> bool:
        return self.state is not None


@dataclass(frozen=True)
class RunJournal:
    directory: Path
    plan: ExecutionPlan
    run_id: str
    created_at_ns: int

    @classmethod
    def create(
        cls, root: str | Path, plan: ExecutionPlan, *, run_id: str | None = None
    ) -> RunJournal:
        identifier = snapshot_id(uuid4().hex if run_id is None else run_id)
        payload = _sealed(
            canonical_json(
                {
                    "format": "pipewhy.execution-run",
                    "version": 1,
                    "run_id": identifier,
                    "plan_id": plan.identity,
                    "created_at_ns": str(time_ns()),
                    "plan": decode_json(plan.to_bytes()),
                }
            )
        )
        directory = Path(root) / identifier
        directory.mkdir(parents=True, exist_ok=False)
        for name in ("accepted", "failures"):
            (directory / name).mkdir()
        _publish_document(directory, "run.json", payload)
        return cls.open(directory)

    @classmethod
    def open(cls, directory: str | Path) -> RunJournal:
        directory = Path(directory)
        if directory.is_symlink():
            raise ValueError("Execution run directory must not be a symlink")
        document = decode_json(_read(directory / "run.json"))
        _fields(
            document,
            {"format", "version", "run_id", "plan_id", "created_at_ns", "plan"},
            "execution run",
        )
        if (
            document["format"] != "pipewhy.execution-run"
            or type(document["version"]) is not int
            or document["version"] != 1
        ):
            raise ValueError("Unsupported execution run format/version")
        identifier = snapshot_id(document["run_id"])
        plan = ExecutionPlan.from_bytes(canonical_json(document["plan"]))
        if identifier != directory.name or document["plan_id"] != plan.identity:
            raise ValueError("Execution run directory/plan identities disagree")
        for name in ("accepted", "failures"):
            child = directory / name
            if child.is_symlink() or not child.is_dir():
                raise ValueError("Execution journal requires owned result directories")
        return cls(directory, plan, identifier, _stored_uint(document["created_at_ns"]))

    def _check(self) -> None:
        if self.open(self.directory) != self:
            raise ValueError("Execution journal changed after opening")

    def _results(self, family: str) -> tuple[WorkerResult, ...]:
        self._check()
        values = []
        for path in sorted((self.directory / family).iterdir()):
            if (
                path.name.startswith(".execution-")
                and path.name.endswith(".partial")
                and stat.S_ISREG(path.lstat().st_mode)
            ):
                continue
            result = WorkerResult.from_bytes(_read(path))
            result.validate(self.plan, self.run_id)
            expected = (
                result.task.partition_id
                + (f"-{result.attempt}" if family == "failures" else "")
                + ".json"
            )
            status = "FAILED" if family == "failures" else "COMPLETE"
            if path.name != expected or result.status != status:
                raise ValueError(
                    "Execution receipt filename/status differs from its assignment"
                )
            values.append(result)
        return tuple(values)

    def accepted(self) -> tuple[WorkerResult, ...]:
        return self._results("accepted")

    def failures(self) -> tuple[WorkerResult, ...]:
        return self._results("failures")

    def accept(self, result: WorkerResult) -> bool:
        self._check()
        validated = result.validate(self.plan, self.run_id)
        if validated.state is None:
            raise ValueError("Failed results cannot contribute a complete state")
        for previous in self.failures():
            if previous.task.partition_id == result.task.partition_id and (
                not previous.retryable or previous.attempt >= result.attempt
            ):
                raise ValueError(
                    "Worker result follows a permanent or superseding failed attempt"
                )
        return _publish_document(
            self.directory / "accepted",
            result.task.partition_id + ".json",
            _sealed(result.to_bytes()),
        )

    def record_failure(self, result: WorkerResult) -> bool:
        self._check()
        result.validate(self.plan, self.run_id)
        if result.status != "FAILED":
            raise ValueError("Failure history requires a failed worker envelope")
        if any(
            previous.task.partition_id == result.task.partition_id
            for previous in self.accepted()
        ):
            raise ValueError("Late failures cannot modify an accepted partition")
        return _publish_document(
            self.directory / "failures",
            f"{result.task.partition_id}-{result.attempt}.json",
            _sealed(result.to_bytes()),
        )

    def reconcile(self) -> Reconciliation:
        accepted = {result.task.partition_id: result for result in self.accepted()}
        history = self.failures()
        for previous in history:
            completed = accepted.get(previous.task.partition_id)
            if completed is not None and (
                not previous.retryable or previous.attempt >= completed.attempt
            ):
                raise ValueError(
                    "Accepted results conflict with failed attempt history"
                )
        failed = {result.task.partition_id for result in history} - set(accepted)
        identifiers = tuple(
            self.plan.partition_identity(index)
            for index in range(len(self.plan.partitions))
        )
        missing = tuple(
            identifier
            for identifier in identifiers
            if identifier not in accepted and identifier not in failed
        )
        count = sum(result.records_seen for result in accepted.values())
        state = None
        if len(accepted) == len(identifiers):
            state = FingerprintState.empty(self.plan.context)
            for identifier in identifiers:
                part = accepted[identifier].validate(self.plan, self.run_id).state
                if part is None:
                    raise ValueError("Accepted partition unexpectedly lacks a state")
                state = state.merge(part)
            if state.count != self.plan.expected_records:
                raise ValueError("Execution aggregate count differs from the full plan")
        return Reconciliation(
            self.run_id,
            self.plan.identity,
            self.plan.expected_records,
            count,
            tuple(identifier for identifier in identifiers if identifier in accepted),
            tuple(identifier for identifier in identifiers if identifier in failed),
            missing,
            state,
        )
