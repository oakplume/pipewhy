"""Source-bound worker envelopes; validation precedes any aggregate contribution."""

from array import array
from dataclasses import asdict, dataclass
import re
from typing import NamedTuple

from pipewhy.execution.plan import (
    ExecutionPlan,
    MAX_PLAN_BYTES,
    _stored_uint,
    _text,
    _uint,
)
from pipewhy.fingerprint.records import Mode
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.identities import require_sha256
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json, snapshot_id


@dataclass(frozen=True)
class TaskIdentity:
    run_id: str
    plan_id: str
    partition_id: str
    source_version: str
    source_identity: str
    context_id: str
    backend: str

    def __post_init__(self):
        snapshot_id(self.run_id)
        for name in ("plan_id", "partition_id", "source_identity", "context_id"):
            require_sha256(getattr(self, name), "Worker " + name)
        _text(self.source_version, "worker source version")
        if self.backend not in ("reference", "cpu"):
            raise ValueError("Unsupported worker backend")

    @classmethod
    def from_plan(cls, plan: ExecutionPlan, index: int, run_id: str) -> TaskIdentity:
        return cls(
            run_id,
            plan.identity,
            plan.partition_identity(index),
            plan.source_version,
            plan.source_identity,
            plan.context.identity,
            plan.backend,
        )

    @classmethod
    def from_dict(cls, document) -> TaskIdentity:
        _fields(
            document,
            {
                "run_id",
                "plan_id",
                "partition_id",
                "source_version",
                "source_identity",
                "context_id",
                "backend",
            },
            "worker task identity",
        )
        return cls(**document)


class ValidatedResult(NamedTuple):
    partition_index: int
    state: FingerprintState | None


@dataclass(frozen=True)
class WorkerResult:
    task: TaskIdentity
    attempt: int
    status: str
    state_words: tuple[int, ...]
    records_seen: int
    reason: str | None = None
    retryable: bool = False

    def __post_init__(self):
        if type(self.task) is not TaskIdentity:
            raise ValueError("Worker result requires a validated task identity")
        _uint(self.attempt, "attempt")
        if not 1 <= self.attempt <= 10:
            raise ValueError("Worker attempt must be from 1 through 10")
        _uint(self.records_seen, "records seen")
        if type(self.state_words) is not tuple:
            raise ValueError("Worker state words must be an immutable tuple")
        for word in self.state_words:
            _uint(word, "state word")
        if type(self.retryable) is not bool:
            raise ValueError("Worker retryability must be boolean")
        if self.status == "COMPLETE":
            if len(self.state_words) != 8 or self.reason is not None or self.retryable:
                raise ValueError("Complete worker result requires only a C3 state")
        elif self.status == "FAILED":
            if (
                self.state_words
                or type(self.reason) is not str
                or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", self.reason) is None
            ):
                raise ValueError(
                    "Failed worker result requires a safe reason and no state"
                )
            if self.retryable and self.reason not in (
                "WORKER_LOST",
                "WORKER_TIMEOUT",
                "TRANSPORT_UNAVAILABLE",
            ):
                raise ValueError("Permanent worker failures cannot request retry")
        else:
            raise ValueError("Unsupported worker result status")

    def validate(self, plan: ExecutionPlan, run_id: str) -> ValidatedResult:
        indices = {
            plan.partition_identity(index): index
            for index in range(len(plan.partitions))
        }
        if self.task.partition_id not in indices:
            raise ValueError("Worker result names an unplanned partition")
        index = indices[self.task.partition_id]
        if (
            self.task != TaskIdentity.from_plan(plan, index, run_id)
            or self.attempt > plan.max_attempts
        ):
            raise ValueError(
                "Worker result differs from the assigned run/source/context/policy"
            )
        partition = plan.partitions[index]
        if self.records_seen > partition.count:
            raise ValueError("Worker progress exceeds the assigned count")
        if self.status == "FAILED":
            return ValidatedResult(index, None)
        state = FingerprintState.from_words(plan.context, array("Q", self.state_words))
        expected_start = (
            NULL_ID if plan.context.mode is Mode.MULTISET else partition.start
        )
        if (
            state.count != partition.count
            or state.start != expected_start
            or self.records_seen != state.count
        ):
            raise ValueError("Worker C3 state count/range differs from the assignment")
        return ValidatedResult(index, state)

    def to_bytes(self) -> bytes:
        payload = canonical_json(
            {
                "format": "pipewhy.worker-result",
                "version": 1,
                "task": asdict(self.task),
                "attempt": str(self.attempt),
                "status": self.status,
                "state_words": [str(word) for word in self.state_words],
                "records_seen": str(self.records_seen),
                "reason": self.reason,
                "retryable": self.retryable,
            }
        )
        if len(payload) > MAX_PLAN_BYTES:
            raise ValueError("Worker result exceeds the metadata limit")
        return payload

    @classmethod
    def from_bytes(cls, payload: bytes) -> WorkerResult:
        if len(payload) > MAX_PLAN_BYTES:
            raise ValueError("Worker result exceeds the metadata limit")
        document = decode_json(payload)
        _fields(
            document,
            {
                "format",
                "version",
                "task",
                "attempt",
                "status",
                "state_words",
                "records_seen",
                "reason",
                "retryable",
            },
            "worker result",
        )
        if (
            document["format"] != "pipewhy.worker-result"
            or type(document["version"]) is not int
            or document["version"] != 1
        ):
            raise ValueError("Unsupported worker result format/version")
        if type(document["state_words"]) is not list:
            raise ValueError("Worker state words must be a list")
        return cls(
            TaskIdentity.from_dict(document["task"]),
            _stored_uint(document["attempt"]),
            document["status"],
            tuple(_stored_uint(word) for word in document["state_words"]),
            _stored_uint(document["records_seen"]),
            document["reason"],
            document["retryable"],
        )
