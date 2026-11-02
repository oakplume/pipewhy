from array import array
from dataclasses import FrozenInstanceError
from hashlib import sha256

import pytest

from pipewhy.fingerprint.records import FingerprintContext, Mode, record_contribution
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import encode_record

SCHEMA = sha256(b"field 0 uint64").hexdigest()
MULTISET = FingerprintContext(SCHEMA)
ORDERED = FingerprintContext(SCHEMA, mode=Mode.ORDERED)


@pytest.mark.parametrize("context", [MULTISET, ORDERED])
def test_empty_and_single_record_states(context):
    empty = FingerprintState.empty(context)
    assert empty.count == empty.total == 0
    assert empty.start == (NULL_ID if context.mode is Mode.MULTISET else 0)
    assert fingerprint([], context) == empty
    record = encode_record([(0, 42)])
    single = empty.add(record)
    assert single.count == 1
    assert single.total == record_contribution(
        record, context, position=0 if context.mode is Mode.ORDERED else None
    )
    assert fingerprint([record], context) == single
    assert empty.count == empty.total == 0
    with pytest.raises(FrozenInstanceError):
        setattr(single, "count", 0)


def test_modular_addition_carries_across_all_four_limbs():
    left = FingerprintState(MULTISET, NULL_ID, 2, 2**256 - 1)
    right = FingerprintState(MULTISET, NULL_ID, 1, 42)
    merged = left.merge(right)
    assert merged.count == 3
    assert merged.total == 41
    assert merged.words.tolist() == [1, 0, NULL_ID, 3, 41, 0, 0, 0]
    assert right.merge(left) == merged
    assert left.merge(FingerprintState.empty(MULTISET)) == left
    assert FingerprintState.empty(MULTISET).merge(left) == left


@pytest.mark.parametrize("context,start", [(MULTISET, NULL_ID), (ORDERED, 7)])
def test_state_wire_layout_is_exact_and_round_trips_independently(context, start):
    total = 4 + (3 << 64) + (2 << 128) + (1 << 192)
    state = FingerprintState(context, start, 2, total)
    expected = [1, int(context.mode is Mode.ORDERED), start, 2, 4, 3, 2, 1]
    assert state.words.tolist() == expected
    assert FingerprintState.from_words(context, array("Q", expected)) == state
    exported = state.words
    exported[4] = 99
    assert state.words.tolist() == expected


def test_ordered_merge_preserves_global_range_and_empty_offsets():
    left = FingerprintState(ORDERED, 7, 2, 42)
    right = FingerprintState(ORDERED, 9, 1, 100)
    assert left.merge(right) == FingerprintState(ORDERED, 7, 3, 142)
    assert FingerprintState.empty(ORDERED, start=7).merge(left) == left
    assert left.merge(FingerprintState.empty(ORDERED, start=9)) == left
    for other in (
        left,
        FingerprintState(ORDERED, 10, 1, 1),
        FingerprintState.empty(ORDERED, start=7),
    ):
        with pytest.raises(ValueError, match="must be adjacent"):
            left.merge(other)
    with pytest.raises(ValueError, match="must be adjacent"):
        right.merge(left)


def test_ordered_partition_matches_whole_stream_using_global_positions():
    records = [encode_record([(0, value)]) for value in range(5)]
    left = fingerprint(records[:2], ORDERED, start=7)
    right = fingerprint(records[2:], ORDERED, start=9)
    assert left.merge(right) == fingerprint(iter(records), ORDERED, start=7)
    assert fingerprint(records, ORDERED, start=0) != fingerprint(
        records, ORDERED, start=7
    )


@pytest.mark.parametrize(
    "start,count,total,error",
    [
        (True, 1, 0, ValueError),
        (-1, 1, 0, ValueError),
        (NULL_ID + 1, 1, 0, ValueError),
        (NULL_ID, True, 0, ValueError),
        (NULL_ID, -1, 0, ValueError),
        (NULL_ID, NULL_ID + 1, 0, OverflowError),
        (NULL_ID, 1, True, ValueError),
        (NULL_ID, 1, -1, ValueError),
        (NULL_ID, 1, 2**256, ValueError),
        (0, 1, 0, ValueError),
        (NULL_ID, 0, 1, ValueError),
    ],
)
def test_invalid_states_fail_instead_of_wrapping_or_coercing(
    start, count, total, error
):
    with pytest.raises(error):
        FingerprintState(MULTISET, start, count, total)


@pytest.mark.parametrize("start", [True, 1])
def test_multiset_cannot_silently_ignore_start_offsets(start):
    with pytest.raises(ValueError, match="does not accept a start"):
        FingerprintState.empty(MULTISET, start=start)


def test_count_and_ordered_range_overflow_fail():
    record = encode_record([])
    maximum = FingerprintState(MULTISET, NULL_ID, NULL_ID, 0)
    with pytest.raises(OverflowError, match="count"):
        maximum.add(record)
    with pytest.raises(OverflowError, match="count"):
        maximum.merge(FingerprintState(MULTISET, NULL_ID, 1, 1))
    with pytest.raises(OverflowError, match="range"):
        FingerprintState(ORDERED, NULL_ID, 1, 0)
    with pytest.raises(OverflowError, match="range"):
        FingerprintState.empty(ORDERED, start=NULL_ID).add(record)


@pytest.mark.parametrize(
    "other",
    [
        FingerprintState.empty(ORDERED),
        FingerprintState.empty(FingerprintContext("0" * 64)),
    ],
)
def test_merging_incompatible_contexts_fails(other):
    with pytest.raises(ValueError, match="contexts are incompatible"):
        FingerprintState.empty(MULTISET).merge(other)


@pytest.mark.parametrize(
    "words,error",
    [
        (array("Q", [1]), "exactly eight uint64"),
        (array("q", [1, 0, 0, 0, 0, 0, 0, 0]), "exactly eight uint64"),
        (array("Q", [2, 0, NULL_ID, 0, 0, 0, 0, 0]), "version or mode"),
        (array("Q", [1, 2, NULL_ID, 0, 0, 0, 0, 0]), "version or mode"),
        (array("Q", [1, 1, 0, 0, 0, 0, 0, 0]), "wire mode is incompatible"),
        (array("Q", [1, 0, NULL_ID, 0, 1, 0, 0, 0]), "zero sum"),
    ],
)
def test_malformed_wire_state_is_rejected(words, error):
    with pytest.raises(ValueError, match=error):
        FingerprintState.from_words(MULTISET, words)
