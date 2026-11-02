"""Validate borrowed C1 lineage edges without importing containment semantics."""

from array import array
from collections.abc import Buffer, Mapping
from dataclasses import dataclass
from enum import IntEnum
from types import MappingProxyType

from pipewhy.compare.alignment import _indexed_ids
from pipewhy.model.tables import validate_columns, validate_relationships
from pipewhy.snapshots.manifest import snapshot_id


class Relation(IntEnum):
    COPY = 0
    TRANSFORM = 1
    DERIVED = 2


@dataclass(frozen=True)
class LineageContext:
    source_namespace: str
    source_version: str
    scope: str
    coverage: str
    failures: tuple[str, ...] = ()
    snapshot_id: str | None = None

    def __post_init__(self):
        for value in (self.source_namespace, self.source_version, self.scope):
            if type(value) is not str or not value:
                raise ValueError("Lineage context requires nonempty source/scope text")
            value.encode("utf-8")
        if self.coverage not in ("COMPLETE_WITHIN_SCOPE", "PARTIAL", "UNKNOWN"):
            raise ValueError("Unsupported lineage coverage")
        if type(self.failures) is not tuple:
            raise ValueError("Lineage failures must be an immutable tuple")
        for failure in self.failures:
            if type(failure) is not str or not failure:
                raise ValueError("Lineage failures must be nonempty strings")
            failure.encode("utf-8")
        if self.coverage == "COMPLETE_WITHIN_SCOPE" and self.failures:
            raise ValueError("Complete lineage inventory cannot contain failures")
        if self.coverage != "COMPLETE_WITHIN_SCOPE" and not self.failures:
            raise ValueError("Lineage completeness must agree with failure evidence")
        if self.snapshot_id is not None:
            snapshot_id(self.snapshot_id)


class LineageGraph:
    """Borrow read-only exports; callers keep every source alias stable during use."""

    __slots__ = (
        "_context",
        "_artifact_ids",
        "_sorted_ids",
        "_columns",
        "_evidence_ids",
        "_transform_ids",
    )

    def __init__(
        self,
        context: LineageContext,
        artifact_ids: Buffer,
        columns: Mapping[str, Buffer],
        *,
        evidence_ids: Buffer,
        transform_ids: Buffer,
    ):
        if type(context) is not LineageContext:
            raise TypeError("Lineage graph requires a LineageContext")
        self._context = context
        identifiers, order = _indexed_ids(artifact_ids)
        self._artifact_ids = identifiers.toreadonly()
        self._sorted_ids = memoryview(
            array("Q", (identifiers[index] for index in order)).tobytes()
        ).cast("Q")
        self._evidence_ids = _indexed_ids(evidence_ids, label="Evidence IDs")[
            0
        ].toreadonly()
        self._transform_ids = _indexed_ids(transform_ids, label="Transform IDs")[
            0
        ].toreadonly()
        validate_relationships(
            "edges",
            columns,
            reference_ids={
                "artifact_ids": self._artifact_ids,
                "evidence_ids": self._evidence_ids,
                "transform_ids": self._transform_ids,
            },
        )
        self._columns = MappingProxyType(
            {
                name: view.buffer.toreadonly()
                for name, view in validate_columns("edges", columns).items()
            }
        )

    @property
    def context(self) -> LineageContext:
        return self._context

    @property
    def artifact_ids(self) -> memoryview:
        return self._artifact_ids

    @property
    def sorted_ids(self) -> memoryview:
        return self._sorted_ids

    @property
    def columns(self) -> Mapping[str, memoryview]:
        return self._columns

    @property
    def evidence_ids(self) -> memoryview:
        return self._evidence_ids

    @property
    def transform_ids(self) -> memoryview:
        return self._transform_ids

    @property
    def edge_count(self) -> int:
        return len(self.columns["edge_id"])
