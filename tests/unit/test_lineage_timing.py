from array import array
import random

import pytest

from pipewhy.lineage import (
    ObservationWindows,
    RankingStatus,
    TimingReason,
    rank_earliest,
)
from pipewhy.lineage.timing import WINDOW_COLUMNS
from pipewhy.model.tables import NULL_ID


def _columns(rows):
    return {
        name: array("Q", (row[index] for row in rows))
        for index, name in enumerate(WINDOW_COLUMNS)
    }


@pytest.mark.parametrize(
    "intervals,earliest,status",
    [
        ([], [], RankingStatus.EMPTY),
        ([(0, 0, 0, 1)], [0], RankingStatus.UNIQUE_EARLIEST),
        ([(NULL_ID, NULL_ID, 0, 1)], [0], RankingStatus.UNIQUE_EARLIEST),
        (
            [(10, 10, 0, 1), (0, 0, 0, 1), (20, 20, 0, 1)],
            [1],
            RankingStatus.UNIQUE_EARLIEST,
        ),
        ([(10, 10, 0, 1), (10, 10, 0, 1)], [0, 1], RankingStatus.AMBIGUOUS),
        ([(0, 10, 0, 1), (10, 20, 0, 1)], [0, 1], RankingStatus.AMBIGUOUS),
        (
            [(0, 10, 0, 1), (5, 15, 0, 1), (11, 20, 0, 1)],
            [0, 1],
            RankingStatus.AMBIGUOUS,
        ),
        (
            [(0, NULL_ID, 0, 1), (1, 1, 0, 1), (2, 2, 0, 1)],
            [0, 1],
            RankingStatus.AMBIGUOUS,
        ),
        (
            [(0, 0, NULL_ID, 0), (0, 0, 0, 1), (1, 1, 0, 1)],
            [0, 1],
            RankingStatus.UNKNOWN,
        ),
        ([(0, 1, NULL_ID, 1), (0, 0, 0, 1)], [0, 1], RankingStatus.UNKNOWN),
    ],
)
def test_earliest_preserves_explicit_boundary_and_unknown_semantics(
    timed_candidates, intervals, earliest, status
):
    divergence, windows = timed_candidates(intervals)
    result = rank_earliest(divergence, windows)
    assert result.status is status
    assert result.earliest_candidate_indices.tolist() == earliest
    assert result.divergence is divergence and result.windows is windows
    assert result.columns["candidate_index"].tolist() == list(range(len(intervals)))
    assert result.columns["window_index"].tolist() == list(
        reversed(range(len(intervals)))
    )
    assert not hasattr(result.columns, "__setitem__")
    assert all(values.readonly for values in result.columns.values())
    assert result.earliest_candidate_indices.readonly
    assert result.columns["reason"].format == "B"
    if earliest:
        with pytest.raises(TypeError):
            result.earliest_candidate_indices[0] = 8


def test_clock_domains_are_never_inferred_from_integer_units(timed_candidates):
    divergence, windows = timed_candidates(
        [(0, 0, 0, 1), (1, 1, 1, 1), (2, 2, 1, 1)], clocks=("clock A", "clock B")
    )
    result = rank_earliest(divergence, windows)
    assert result.status is RankingStatus.UNKNOWN
    assert result.earliest_candidate_indices.tolist() == [0, 1]
    assert result.columns["reason"].tolist() == [
        TimingReason.EARLIEST_WITHIN_CLOCK,
        TimingReason.EARLIEST_WITHIN_CLOCK,
        TimingReason.DEFINITELY_LATER,
    ]


def test_omitted_or_missing_timing_stays_unknown_even_with_numeric_data_times(
    timed_candidates,
):
    divergence, _ = timed_candidates([(10, 10, 0, 1), (20, 20, 0, 1)])
    for windows in (
        None,
        ObservationWindows(divergence.comparison.after.snapshot_id, _columns([])),
    ):
        result = rank_earliest(divergence, windows)
        assert result.status is RankingStatus.UNKNOWN
        assert result.columns["window_index"].tolist() == [NULL_ID, NULL_ID]
        assert result.columns["time_valid"].tolist() == [0, 0]
        assert result.columns["reason"].tolist() == [TimingReason.UNKNOWN_TIME] * 2
        assert result.earliest_candidate_indices.tolist() == [0, 1]


def test_known_window_without_clock_preserves_endpoints(timed_candidates):
    divergence, windows = timed_candidates([(0, 10, NULL_ID, 1)], clocks=())
    result = rank_earliest(divergence, windows)
    assert result.status is RankingStatus.UNKNOWN
    assert result.columns["reason"].tolist() == [TimingReason.UNKNOWN_CLOCK]
    assert result.columns["started_at_ns"].tolist() == [0]
    assert result.columns["finished_at_ns"].tolist() == [10]
    assert result.columns["time_valid"].tolist() == [1]


def test_non_candidate_windows_cannot_make_a_candidate_definitely_later(
    timed_candidates,
):
    divergence, _ = timed_candidates([(10, 10, 0, 1)])
    windows = ObservationWindows(
        divergence.comparison.after.snapshot_id,
        _columns([(999, 0, 0, 0, 1), (100, 10, 10, 0, 1)]),
        clock_domains=("clock",),
    )
    result = rank_earliest(divergence, windows)
    assert result.status is RankingStatus.UNIQUE_EARLIEST
    assert result.earliest_candidate_indices.tolist() == [0]
    assert result.columns["window_index"].tolist() == [1]


@pytest.mark.parametrize("seed", range(32))
def test_flat_ranking_agrees_with_independent_pairwise_interval_oracle(
    timed_candidates, seed
):
    rng = random.Random(seed)
    intervals = []
    for _ in range(rng.randrange(1, 12)):
        choice = rng.randrange(5)
        start = rng.randrange(31)
        finish = start + rng.randrange(12)
        intervals.append(
            (0, 0, NULL_ID, 0)
            if choice == 0
            else (start, finish, NULL_ID if choice == 1 else rng.randrange(2), 1)
        )
    divergence, windows = timed_candidates(intervals, clocks=("clock A", "clock B"))
    expected = [
        index
        for index, current in enumerate(intervals)
        if not any(
            current[3]
            and prior[3]
            and current[2] != NULL_ID
            and current[2] == prior[2]
            and prior[1] < current[0]
            for prior in intervals
        )
    ]
    result = rank_earliest(divergence, windows)
    assert result.earliest_candidate_indices.tolist() == expected
    assert result.columns["earliest"].tolist() == [
        int(index in expected) for index in range(len(intervals))
    ]


@pytest.mark.parametrize(
    "rows,match",
    [
        ([(NULL_ID, 0, 0, 0, 1)], "non-sentinel"),
        ([(1, 0, 0, 0, 1), (1, 0, 0, 0, 1)], "unique"),
        ([(1, 0, 0, NULL_ID, 2)], "validity"),
        ([(1, 1, 1, NULL_ID, 0)], "Unknown observation"),
        ([(1, 0, 0, 0, 0)], "Unknown observation"),
        ([(1, 2, 1, 0, 1)], "window or clock"),
        ([(1, 0, 0, 1, 1)], "window or clock"),
    ],
)
def test_invalid_windows_are_explicit_errors(rows, match):
    with pytest.raises(ValueError, match=match):
        ObservationWindows("b" * 32, _columns(rows), clock_domains=("clock",))


@pytest.mark.parametrize("clocks", [["clock"], ("",), (1,), ("clock", "clock")])
def test_clock_dictionary_requires_unique_nonempty_names(clocks):
    with pytest.raises(ValueError, match="clock"):
        ObservationWindows("b" * 32, _columns([]), clock_domains=clocks)


def test_window_schema_and_dtypes_are_enforced():
    columns = _columns([(1, 0, 0, 0, 1)])
    with pytest.raises(ValueError, match="column set"):
        ObservationWindows("b" * 32, {})
    columns["time_valid"] = array("B", [1])
    with pytest.raises(TypeError, match="uint64"):
        ObservationWindows("b" * 32, columns)
    columns["time_valid"] = array("Q")
    with pytest.raises(ValueError, match="align"):
        ObservationWindows("b" * 32, columns)


def test_window_properties_retain_owner_and_cannot_be_reassigned():
    columns = _columns([(1, 0, 0, NULL_ID, 1)])
    windows = ObservationWindows("b" * 32, columns)
    assert windows.snapshot_id == "b" * 32 and windows.clock_domains == ()
    assert windows.columns["observation_id"].obj is columns["observation_id"]
    assert all(view.readonly for view in windows.columns.values())
    assert not hasattr(windows.columns, "__setitem__")
    for name, value in (
        ("snapshot_id", "a" * 32),
        ("clock_domains", ("clock",)),
        ("columns", {}),
    ):
        with pytest.raises(AttributeError):
            setattr(windows, name, value)


def test_timing_must_bind_snapshot_and_contain_captured_timestamp(timed_candidates):
    divergence, _ = timed_candidates([(10, 10, 0, 1)])
    with pytest.raises(ValueError, match="after snapshot"):
        rank_earliest(divergence, ObservationWindows("f" * 32, _columns([])))
    windows = ObservationWindows(
        divergence.comparison.after.snapshot_id,
        _columns([(100, 11, 12, 0, 1)]),
        clock_domains=("clock",),
    )
    with pytest.raises(ValueError, match="outside its declared"):
        rank_earliest(divergence, windows)


@pytest.mark.parametrize("invalid", [None, object(), {}])
def test_ranking_requires_divergence_result(invalid):
    with pytest.raises(TypeError, match="DivergenceResult"):
        rank_earliest(invalid)


@pytest.mark.parametrize("invalid", [object(), {}])
def test_ranking_requires_timing_view(timed_candidates, invalid):
    divergence, _ = timed_candidates([])
    with pytest.raises(TypeError, match="ObservationWindows"):
        rank_earliest(divergence, invalid)
