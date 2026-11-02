"""Validated flat historical observations with borrowed C1 buffer lifetimes."""

from array import array
from bisect import bisect_left
from collections.abc import Buffer, Mapping
from types import MappingProxyType

from pipewhy.compare.alignment import _indexed_ids
from pipewhy.compare.context import ComparisonContext, RESOLUTIONS
from pipewhy.fingerprint.records import ALGORITHM_ID
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID, _validate_parent_indices

BYTE_COLUMNS = ("level", "observation_status", "read_complete")
ROW_COLUMNS = (
    "artifact_id",
    "parent_id",
    "level",
    "observation_id",
    "observed_at_ns",
    "observation_status",
    "read_complete",
    "fingerprint_offset",
    "fingerprint_length",
)


class ArtifactObservations:
    """Borrow readonly exports; callers keep source aliases stable for the view's lifetime."""

    __slots__ = ("_context", "_columns", "_sorted_ids", "_order")

    def __init__(
        self, context: ComparisonContext, columns: Mapping[str, Buffer]
    ) -> None:
        if set(columns) != set(ROW_COLUMNS) | {"fingerprint_words"}:
            raise ValueError("Unsupported comparison observation column set")
        views = {name: IntegerView(source) for name, source in columns.items()}
        for name, view in views.items():
            expected = "uint8" if name in BYTE_COLUMNS else "uint64"
            if view.dtype != expected:
                raise TypeError(f"Comparison {name} requires {expected}")
        size = views["artifact_id"].length
        if any(views[name].length != size for name in ROW_COLUMNS):
            raise ValueError("Comparison observation row columns must align")
        self._context = context
        self._columns = MappingProxyType(
            {name: view.buffer.toreadonly() for name, view in views.items()}
        )
        identifiers, self._order = _indexed_ids(self._columns["artifact_id"])
        self._sorted_ids = array("Q", (identifiers[index] for index in self._order))
        _indexed_ids(
            array(
                "Q",
                (
                    value
                    for value in self._columns["observation_id"]
                    if value != NULL_ID
                ),
            ),
            label="Observation IDs",
        )
        capacity = len(self._columns["fingerprint_words"])
        for row in range(size):
            level = self._columns["level"][row]
            status = self._columns["observation_status"][row]
            complete = self._columns["read_complete"][row]
            observation = self._columns["observation_id"][row]
            offset, length = (
                self._columns["fingerprint_offset"][row],
                self._columns["fingerprint_length"][row],
            )
            if (
                level > RESOLUTIONS[context.resolution]
                or status not in (0, 1, 2)
                or complete not in (0, 1)
            ):
                raise ValueError(
                    "Unsupported observation level, status or read-completeness code"
                )
            if complete and status != 1:
                raise ValueError("Noncaptured observations cannot claim complete reads")
            if level == 0 and (status != 0 or observation != NULL_ID):
                raise ValueError(
                    "Structural containers cannot carry direct observations"
                )
            if observation == NULL_ID and (
                self._columns["observed_at_ns"][row] != 0 or status != 0
            ):
                raise ValueError(
                    "Null observation IDs require unknown status and zero timestamp"
                )
            if (status == 1) != (length > 0):
                raise ValueError("Captured state does not match fingerprint length")
            if offset > capacity or length > capacity - offset:
                raise ValueError("Observation fingerprint slice exceeds storage")
            if status == 1 and context.algorithm_id == ALGORITHM_ID:
                self._state(row)
        _validate_parent_indices(
            array(
                "Q", (self._position(parent) for parent in self._columns["parent_id"])
            ),
            "Observation containment has a cycle",
        )

    @property
    def context(self) -> ComparisonContext:
        return self._context

    @property
    def columns(self) -> Mapping[str, memoryview]:
        return self._columns

    @property
    def size(self) -> int:
        return len(self._columns["artifact_id"])

    def _position(self, identifier: int) -> int:
        position = bisect_left(self._sorted_ids, identifier)
        if (
            position == len(self._sorted_ids)
            or self._sorted_ids[position] != identifier
        ):
            return NULL_ID
        return self._order[position]

    def _state(self, row: int) -> FingerprintState:
        offset, length = (
            self._columns["fingerprint_offset"][row],
            self._columns["fingerprint_length"][row],
        )
        return FingerprintState.from_words(
            self.context.fingerprint,
            self._columns["fingerprint_words"][offset : offset + length],
        )
