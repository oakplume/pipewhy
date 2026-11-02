"""Rank observed divergence intervals only within explicitly identified clocks."""

from array import array
from bisect import bisect_left
from collections.abc import Buffer, Mapping
from enum import IntEnum
from types import MappingProxyType
from typing import NamedTuple

from pipewhy.compare.alignment import _indexed_ids
from pipewhy.compare.results import freeze_columns
from pipewhy.lineage.divergence import DivergenceResult
from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import snapshot_id as validate_snapshot_id

WINDOW_COLUMNS = (
    "observation_id",
    "started_at_ns",
    "finished_at_ns",
    "clock_id",
    "time_valid",
)


class ObservationWindows:
    """Borrow stable read-only columns; clock names are selected control metadata.

    A known window declares the clock of the captured data observation timestamp.
    This is independent of an edge declaration's or producer operation's time.
    """

    __slots__ = ("_snapshot_id", "_clock_domains", "_columns", "_sorted_ids", "_order")

    def __init__(
        self,
        snapshot_id: str,
        columns: Mapping[str, Buffer],
        *,
        clock_domains: tuple[str, ...] = (),
    ):
        validate_snapshot_id(snapshot_id)
        if type(clock_domains) is not tuple:
            raise ValueError("Observation clocks must be an immutable tuple")
        for domain in clock_domains:
            if type(domain) is not str or not domain:
                raise ValueError("Observation clock names must be nonempty strings")
            domain.encode("utf-8")
        if len(set(clock_domains)) != len(clock_domains):
            raise ValueError("Observation clock names must be unique")
        if set(columns) != set(WINDOW_COLUMNS):
            raise ValueError("Unsupported observation-window column set")
        views = {name: IntegerView(source) for name, source in columns.items()}
        if any(view.dtype != "uint64" for view in views.values()):
            raise TypeError("Observation windows require uint64 columns")
        size = views["observation_id"].length
        if any(view.length != size for view in views.values()):
            raise ValueError("Observation-window columns must align")
        self._snapshot_id, self._clock_domains = snapshot_id, clock_domains
        self._columns = MappingProxyType(
            {name: view.buffer.toreadonly() for name, view in views.items()}
        )
        identifiers, self._order = _indexed_ids(
            self._columns["observation_id"], label="Timed observation IDs"
        )
        self._sorted_ids = array("Q", (identifiers[row] for row in self._order))
        for row in range(size):
            start, finish, clock, valid = (
                self._columns[name][row] for name in WINDOW_COLUMNS[1:]
            )
            if valid not in (0, 1):
                raise ValueError("Observation time validity must be zero or one")
            if not valid:
                if start != 0 or finish != 0 or clock != NULL_ID:
                    raise ValueError(
                        "Unknown observation times require zero endpoints and null clock"
                    )
            elif start > finish or (clock != NULL_ID and clock >= len(clock_domains)):
                raise ValueError("Observation window or clock reference is invalid")

    @property
    def snapshot_id(self) -> str:
        return self._snapshot_id

    @property
    def clock_domains(self) -> tuple[str, ...]:
        return self._clock_domains

    @property
    def columns(self) -> Mapping[str, memoryview]:
        return self._columns

    def _position(self, observation_id):
        row = bisect_left(self._sorted_ids, observation_id)
        return (
            self._order[row]
            if row < len(self._sorted_ids) and self._sorted_ids[row] == observation_id
            else NULL_ID
        )


class RankingStatus(IntEnum):
    EMPTY = 0
    UNIQUE_EARLIEST = 1
    AMBIGUOUS = 2
    UNKNOWN = 3


class TimingReason(IntEnum):
    UNKNOWN_TIME = 0
    UNKNOWN_CLOCK = 1
    EARLIEST_WITHIN_CLOCK = 2
    DEFINITELY_LATER = 3


class EarliestResult(NamedTuple):
    divergence: DivergenceResult
    windows: ObservationWindows | None
    status: RankingStatus
    columns: Mapping[str, memoryview]
    earliest_candidate_indices: memoryview


def rank_earliest(
    divergence: DivergenceResult, windows: ObservationWindows | None = None
) -> EarliestResult:
    """Retain candidates with no definitely earlier interval in their declared clock.

    Unknown times/clocks remain unresolved alongside each clock's earliest set.
    Equal/touching/overlapping intervals are not ordered by IDs or input position.
    """
    if type(divergence) is not DivergenceResult:
        raise TypeError("Earliest ranking requires a DivergenceResult")
    if windows is not None and type(windows) is not ObservationWindows:
        raise TypeError("Earliest ranking requires ObservationWindows or None")
    if (
        windows is not None
        and windows.snapshot_id != divergence.comparison.after.snapshot_id
    ):
        raise ValueError("Observation timing must bind the after snapshot")
    columns = {
        name: array("B" if name == "reason" else "Q")
        for name in (
            "candidate_index",
            "window_index",
            "started_at_ns",
            "finished_at_ns",
            "clock_id",
            "time_valid",
            "earliest",
            "reason",
        )
    }
    clock_count = len(windows.clock_domains) if windows is not None else 0
    first_finish = array("Q", [NULL_ID]) * clock_count
    clock_used = bytearray(clock_count)
    incomplete = False
    comparison = divergence.comparison.columns
    for candidate, comparison_row in enumerate(
        divergence.candidates["comparison_index"]
    ):
        observation = comparison["after_observation_id"][comparison_row]
        row = windows._position(observation) if windows is not None else NULL_ID
        start = finish = valid = 0
        clock = NULL_ID
        if windows is not None and row != NULL_ID:
            start, finish, clock, valid = (
                windows.columns[name][row] for name in WINDOW_COLUMNS[1:]
            )
        if valid:
            timestamp = comparison["after_observed_at_ns"][comparison_row]
            if not start <= timestamp <= finish:
                raise ValueError(
                    "Observation timestamp is outside its declared data window"
                )
        if valid and clock != NULL_ID:
            first_finish[clock] = min(first_finish[clock], finish)
            clock_used[clock] = 1
        else:
            incomplete = True
        for name, value in zip(
            columns,
            (candidate, row, start, finish, clock, valid, 1, TimingReason.UNKNOWN_TIME),
            strict=True,
        ):
            columns[name].append(value)
    earliest = array("Q")
    for row, valid in enumerate(columns["time_valid"]):
        clock = columns["clock_id"][row]
        reason = TimingReason.UNKNOWN_TIME
        if valid:
            if clock == NULL_ID:
                reason = TimingReason.UNKNOWN_CLOCK
            elif first_finish[clock] < columns["started_at_ns"][row]:
                columns["earliest"][row] = 0
                reason = TimingReason.DEFINITELY_LATER
            else:
                reason = TimingReason.EARLIEST_WITHIN_CLOCK
        columns["reason"][row] = reason
        if columns["earliest"][row]:
            earliest.append(row)
    if not columns["candidate_index"]:
        status = RankingStatus.EMPTY
    elif incomplete or sum(clock_used) > 1:
        status = RankingStatus.UNKNOWN
    else:
        status = (
            RankingStatus.UNIQUE_EARLIEST
            if len(earliest) == 1
            else RankingStatus.AMBIGUOUS
        )
    return EarliestResult(
        divergence,
        windows,
        status,
        freeze_columns(columns),
        memoryview(earliest.tobytes()).cast("Q"),
    )
