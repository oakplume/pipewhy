"""Resolve exact captured identities without first-match guesses or current reads."""

from array import array
from bisect import bisect_left
from collections.abc import Buffer, Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import NamedTuple

from pipewhy.compare.alignment import _indexed_ids
from pipewhy.model.identities import require_id
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, _validate_parent_indices, validate_columns
from pipewhy.snapshots.manifest import SnapshotMetadata
from pipewhy.query.paging import content_identity


@dataclass(frozen=True)
class ArtifactSelector:
    artifact_id: int | None = None
    name: str | None = None
    path: tuple[str, ...] | None = None

    def __post_init__(self):
        if (
            sum(value is not None for value in (self.artifact_id, self.name, self.path))
            != 1
        ):
            raise ValueError("Artifact selectors require exactly one ID, name or path")
        if self.artifact_id is not None:
            require_id(self.artifact_id, "Selected artifact")
        if self.name is not None:
            if type(self.name) is not str:
                raise ValueError("Artifact names must be exact strings")
            self.name.encode("utf-8")
        if self.path is not None:
            if (
                type(self.path) is not tuple
                or not self.path
                or any(type(part) is not str for part in self.path)
            ):
                raise ValueError(
                    "Artifact paths require a nonempty tuple of exact strings"
                )
            for part in self.path:
                part.encode("utf-8")


class SelectionStatus(StrEnum):
    FOUND = "FOUND"
    NOT_FOUND_WITHIN_SCOPE = "NOT_FOUND_WITHIN_SCOPE"
    AMBIGUOUS = "AMBIGUOUS"
    UNAVAILABLE = "UNAVAILABLE"


class SelectionReason(StrEnum):
    MATCH = "MATCH"
    NO_MATCH = "NO_MATCH"
    NOT_UNIQUE = "NOT_UNIQUE"
    DISCOVERY_INCOMPLETE = "DISCOVERY_INCOMPLETE"
    PATH_ANCESTRY_UNAVAILABLE = "PATH_ANCESTRY_UNAVAILABLE"


class Selection(NamedTuple):
    metadata: SnapshotMetadata
    discovery_complete: bool
    selector: ArtifactSelector
    status: SelectionStatus
    reason: SelectionReason
    artifact_id: int
    candidate_count: int
    candidate_ids: memoryview


class ArtifactCatalog:
    """Bind C1 names/containment to one snapshot; artifact aliases stay stable.

    Name dictionary state is copied and owned. Outside-scope parents remain explicit
    and restrict full-path claims, while captured stable IDs can still resolve.
    """

    __slots__ = (
        "_metadata",
        "_discovery_complete",
        "_columns",
        "_labels",
        "_sorted_ids",
        "_order",
        "_parents",
        "_outside_ancestry",
        "_identity",
    )

    def __init__(
        self,
        metadata: SnapshotMetadata,
        columns: Mapping[str, Buffer],
        labels: tuple[Buffer, Buffer, Buffer],
        *,
        discovery_complete: bool,
    ):
        if type(metadata) is not SnapshotMetadata:
            raise TypeError("Artifact catalogs require SnapshotMetadata")
        if type(discovery_complete) is not bool:
            raise ValueError("Catalog discovery completeness must be boolean")
        if type(labels) is not tuple or len(labels) != 3:
            raise ValueError("Catalogs require three captured name dictionary buffers")
        views = validate_columns("artifacts", columns)
        identifiers, self._order = _indexed_ids(columns["artifact_id"])
        self._sorted_ids = memoryview(
            array("Q", (identifiers[row] for row in self._order)).tobytes()
        ).cast("Q")
        self._columns = MappingProxyType(
            {name: view.buffer.toreadonly() for name, view in views.items()}
        )
        self._labels = LabelDictionary.from_arrays(*labels)
        if any(
            identifier >= len(self._labels) for identifier in self._columns["name_id"]
        ):
            raise ValueError("Catalog name reference exceeds captured dictionary")
        self._metadata, self._discovery_complete = metadata, discovery_complete
        self._parents = array(
            "Q", (self._position(parent) for parent in self._columns["parent_id"])
        )
        _validate_parent_indices(
            self._parents, "Catalog containment has a parent cycle"
        )
        self._outside_ancestry = any(
            parent != NULL_ID and self._parents[row] == NULL_ID
            for row, parent in enumerate(self._columns["parent_id"])
        )
        names = dict(
            zip(
                ("names_payload", "names_offsets", "names_lengths"),
                self.name_arrays,
                strict=True,
            )
        )
        self._identity = content_identity(
            {
                "family": "artifact-catalog-v1",
                "metadata": metadata.to_dict(),
                "discovery_complete": discovery_complete,
            },
            {**self._columns, **names},
        )

    @property
    def metadata(self) -> SnapshotMetadata:
        return self._metadata

    @property
    def identity(self) -> str:
        return self._identity

    def name_byte_length(self, name_id: int) -> int:
        return self._labels.encoded_length(name_id)

    @property
    def discovery_complete(self) -> bool:
        return self._discovery_complete

    @property
    def columns(self) -> Mapping[str, memoryview]:
        return self._columns

    @property
    def sorted_ids(self) -> memoryview:
        return self._sorted_ids

    @property
    def name_arrays(self) -> tuple[memoryview, memoryview, memoryview]:
        payload, offsets, lengths = self._labels.export_arrays()
        return (
            memoryview(bytes(payload)),
            memoryview(offsets.tobytes()).cast("Q"),
            memoryview(lengths.tobytes()).cast("Q"),
        )

    def resolve_name(self, name_id: int) -> str:
        return self._labels.resolve(name_id)

    def _position(self, identifier):
        position = bisect_left(self._sorted_ids, identifier)
        return (
            self._order[position]
            if position < len(self._sorted_ids)
            and self._sorted_ids[position] == identifier
            else NULL_ID
        )

    def _matching_rows(self, selector):
        if selector.artifact_id is not None:
            position = self._position(selector.artifact_id)
            return iter(()) if position == NULL_ID else iter((position,))
        if selector.name is not None:
            try:
                name_id = self._labels.lookup(selector.name)
            except KeyError:
                return iter(())
            return (
                row for row in self._order if self._columns["name_id"][row] == name_id
            )
        current = bytearray(len(self._order))
        for depth, part in enumerate(selector.path):
            try:
                name_id = self._labels.lookup(part)
            except KeyError:
                return iter(())
            following = bytearray(len(current))
            for row, name in enumerate(self._columns["name_id"]):
                parent = self._parents[row]
                if name == name_id and (
                    (depth == 0 and self._columns["parent_id"][row] == NULL_ID)
                    or (depth > 0 and parent != NULL_ID and current[parent])
                ):
                    following[row] = 1
            current = following
            if not any(current):
                break
        return (row for row in self._order if current[row])

    def resolve(
        self, selector: ArtifactSelector, *, max_candidates: int = 32
    ) -> Selection:
        if type(selector) is not ArtifactSelector:
            raise TypeError("Catalog resolution requires an ArtifactSelector")
        if type(max_candidates) is not int or not 1 <= max_candidates <= NULL_ID:
            raise ValueError("max_candidates must be a positive uint64 bound")
        candidates = array("Q")
        count = 0
        for row in self._matching_rows(selector):
            count += 1
            if len(candidates) < max_candidates:
                candidates.append(self._columns["artifact_id"][row])
        if count > 1:
            status, reason = SelectionStatus.AMBIGUOUS, SelectionReason.NOT_UNIQUE
        elif count == 1 and selector.artifact_id is not None:
            status, reason = SelectionStatus.FOUND, SelectionReason.MATCH
        elif selector.path is not None and self._outside_ancestry:
            status, reason = (
                SelectionStatus.UNAVAILABLE,
                SelectionReason.PATH_ANCESTRY_UNAVAILABLE,
            )
        elif not self.discovery_complete:
            status, reason = (
                SelectionStatus.UNAVAILABLE,
                SelectionReason.DISCOVERY_INCOMPLETE,
            )
        elif count == 1:
            status, reason = SelectionStatus.FOUND, SelectionReason.MATCH
        else:
            status, reason = (
                SelectionStatus.NOT_FOUND_WITHIN_SCOPE,
                SelectionReason.NO_MATCH,
            )
        return Selection(
            self.metadata,
            self.discovery_complete,
            selector,
            status,
            reason,
            candidates[0] if status is SelectionStatus.FOUND else NULL_ID,
            count,
            memoryview(candidates.tobytes()).cast("Q"),
        )
