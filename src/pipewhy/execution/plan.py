"""Immutable partition inventories; scheduling cannot change their data scope."""

from dataclasses import dataclass
from hashlib import sha256

from pipewhy.fingerprint.records import ALGORITHM_ID, FingerprintContext
from pipewhy.model.identities import require_id, require_sha256
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.arrays import uint64_text
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json

MAX_PLAN_BYTES = 4 * 1024 * 1024


def validate_policy(
    backend: str, workers: int, max_attempts: int, timeout_ms: int, batch_size: int
) -> None:
    if backend not in ("reference", "cpu"):
        raise ValueError(
            "Local process workers support explicit reference or cpu backends"
        )
    for value, maximum, label in (
        (workers, 61, "workers"),
        (max_attempts, 10, "max_attempts"),
        (timeout_ms, 86400000, "timeout_ms"),
        (batch_size, 65536, "batch_size"),
    ):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError(f"Execution {label} must be from 1 through {maximum}")


def _uint(value: int, label: str) -> int:
    if type(value) is not int or not 0 <= value <= NULL_ID:
        raise ValueError(f"Execution {label} must be uint64")
    return value


def _stored_uint(value: object) -> int:
    number = uint64_text(value)
    if str(number) != value:
        raise ValueError("Execution integers require canonical decimal strings")
    return number


def _text(value: str, label: str) -> None:
    if type(value) is not str or not value or "\0" in value:
        raise ValueError(f"Execution {label} requires nonempty text without NUL")
    value.encode("utf-8")


@dataclass(frozen=True)
class Partition:
    selector: str
    start: int
    count: int

    def __post_init__(self):
        _text(self.selector, "input selector")
        _uint(self.start, "range start")
        _uint(self.count, "range count")
        if self.start + self.count > NULL_ID:
            raise ValueError("Execution partition range exceeds uint64")

    def to_dict(self):
        return {
            "selector": self.selector,
            "start": str(self.start),
            "count": str(self.count),
        }

    @classmethod
    def from_dict(cls, document) -> Partition:
        _fields(document, {"selector", "start", "count"}, "execution partition")
        return cls(
            document["selector"],
            _stored_uint(document["start"]),
            _stored_uint(document["count"]),
        )


@dataclass(frozen=True)
class ExecutionPlan:
    source_namespace: str
    source_version: str
    source_identity: str
    scope: str
    artifact_id: int
    context: FingerprintContext
    expected_records: int
    partitions: tuple[Partition, ...]
    backend: str = "reference"
    workers: int = 4
    max_attempts: int = 2
    timeout_ms: int = 600000
    batch_size: int = 128

    def __post_init__(self):
        for value, label in (
            (self.source_namespace, "source namespace"),
            (self.source_version, "source version"),
            (self.scope, "scope"),
        ):
            _text(value, label)
        require_sha256(self.source_identity, "Execution source identity")
        require_id(self.artifact_id, "Execution dataset")
        if type(self.context) is not FingerprintContext:
            raise ValueError("Execution plan requires a C3 fingerprint context")
        _uint(self.expected_records, "expected records")
        validate_policy(
            self.backend,
            self.workers,
            self.max_attempts,
            self.timeout_ms,
            self.batch_size,
        )
        if type(self.partitions) is not tuple or not self.partitions:
            raise ValueError(
                "Execution plan requires an immutable nonempty partition inventory"
            )
        cursor = 0
        seen = set()
        for partition in self.partitions:
            if (
                type(partition) is not Partition
                or partition.start != cursor
                or partition in seen
            ):
                raise ValueError(
                    "Execution partitions must be unique, adjacent and ordered"
                )
            seen.add(partition)
            cursor += partition.count
        if cursor != self.expected_records:
            raise ValueError(
                "Execution partition counts differ from the declared full scope"
            )

    def _source_dict(self):
        return {
            "namespace": self.source_namespace,
            "version": self.source_version,
            "identity": self.source_identity,
            "scope": self.scope,
            "artifact_id": str(self.artifact_id),
            "schema_id": self.context.schema_id,
            "profile_id": self.context.profile_id,
            "mode": str(self.context.mode),
            "algorithm_id": ALGORITHM_ID,
            "context_id": self.context.identity,
        }

    def to_bytes(self) -> bytes:
        payload = canonical_json(
            {
                "format": "pipewhy.execution-plan",
                "version": 1,
                "source": self._source_dict(),
                "expected_records": str(self.expected_records),
                "partitions": [partition.to_dict() for partition in self.partitions],
                "policy": {
                    "backend": self.backend,
                    **{
                        name: str(getattr(self, name))
                        for name in (
                            "workers",
                            "max_attempts",
                            "timeout_ms",
                            "batch_size",
                        )
                    },
                },
            }
        )
        if len(payload) > MAX_PLAN_BYTES:
            raise ValueError("Execution plan exceeds the 4 MiB metadata limit")
        return payload

    @property
    def identity(self) -> str:
        return sha256(self.to_bytes()).hexdigest()

    def partition_identity(self, index: int) -> str:
        if type(index) is not int or not 0 <= index < len(self.partitions):
            raise ValueError("Execution partition index is out of range")
        return sha256(
            canonical_json(
                {
                    "format": "pipewhy.execution-partition",
                    "version": 1,
                    "source": self._source_dict(),
                    "partition": self.partitions[index].to_dict(),
                }
            )
        ).hexdigest()

    @classmethod
    def from_bytes(cls, payload: bytes) -> ExecutionPlan:
        if len(payload) > MAX_PLAN_BYTES:
            raise ValueError("Execution plan exceeds the 4 MiB metadata limit")
        document = decode_json(payload)
        _fields(
            document,
            {"format", "version", "source", "expected_records", "partitions", "policy"},
            "execution plan",
        )
        if (
            document["format"] != "pipewhy.execution-plan"
            or type(document["version"]) is not int
            or document["version"] != 1
        ):
            raise ValueError("Unsupported execution plan format or version")
        source, policy = document["source"], document["policy"]
        _fields(
            source,
            {
                "namespace",
                "version",
                "identity",
                "scope",
                "artifact_id",
                "schema_id",
                "profile_id",
                "mode",
                "algorithm_id",
                "context_id",
            },
            "execution source",
        )
        _fields(
            policy,
            {"backend", "workers", "max_attempts", "timeout_ms", "batch_size"},
            "execution policy",
        )
        context = FingerprintContext(
            source["schema_id"], source["profile_id"], source["mode"]
        )
        if (
            source["algorithm_id"] != ALGORITHM_ID
            or source["context_id"] != context.identity
        ):
            raise ValueError("Execution algorithm/context identity mismatch")
        if type(document["partitions"]) is not list:
            raise ValueError("Execution partitions must be a list")
        return cls(
            source["namespace"],
            source["version"],
            source["identity"],
            source["scope"],
            _stored_uint(source["artifact_id"]),
            context,
            _stored_uint(document["expected_records"]),
            tuple(Partition.from_dict(item) for item in document["partitions"]),
            policy["backend"],
            *(
                _stored_uint(policy[name])
                for name in ("workers", "max_attempts", "timeout_ms", "batch_size")
            ),
        )
