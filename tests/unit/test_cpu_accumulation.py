from array import array
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import random

import pytest

from pipewhy.fingerprint import _cpu_kernels as kernels
from pipewhy.fingerprint.cpu import IV, _runtime, fingerprint_batch, merge
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import EncodedRecord, encode_record

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "fingerprint_v1.json").read_text(
        encoding="utf-8"
    )
)
CONTEXT = FingerprintContext(sha256(b"field 0: integer").hexdigest())


def _batch(records):
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    return pool, offsets, lengths


@pytest.mark.parametrize("case", FIXTURE["datasets"], ids=lambda case: case["name"])
def test_python_and_native_counted_accumulation_match_portable_states(case):
    context = FingerprintContext(
        FIXTURE["schema_id"], FIXTURE["profile_id"], case["mode"]
    )
    records = [
        EncodedRecord(context.profile_id, array("Q", map(int, words)))
        for words in case["records"]
    ]
    pool, offsets, lengths = _batch(records)
    total = [0] * 4
    kernels.accumulate(
        context.header,
        pool,
        offsets,
        lengths,
        case["start"],
        context.mode is Mode.ORDERED,
        total,
        [0] * 41,
        IV,
    )
    expected = list(map(int, case["state_words"]))
    assert total == expected[4:]
    assert (
        fingerprint_batch(
            pool, offsets, lengths, context, start=case["start"]
        ).words.tolist()
        == expected
    )
    assert _runtime()[3].nopython_signatures


@pytest.mark.parametrize("mode", [Mode.MULTISET, Mode.ORDERED])
@pytest.mark.parametrize("size", [0, 1, 2, 31, 127])
def test_native_serial_accumulation_and_partition_merge_match_reference(mode, size):
    context = replace(CONTEXT, mode=mode)
    start = NULL_ID - size if mode is Mode.ORDERED else 0
    generator = random.Random(117 + size)
    records = [encode_record([(0, generator.getrandbits(64))]) for _ in range(size)]
    expected = fingerprint(records, context, start=start)
    assert fingerprint_batch(*_batch(records), context, start=start) == expected
    split = size // 2
    left = fingerprint_batch(*_batch(records[:split]), context, start=start)
    right = fingerprint_batch(
        *_batch(records[split:]),
        context,
        start=start + split if mode is Mode.ORDERED else 0,
    )
    assert merge(left, right) == expected


@pytest.mark.parametrize(
    "left,right",
    [
        (0, 0),
        (NULL_ID, 1),
        ((1 << 128) - 1, 1),
        ((1 << 192) - 1, 1),
        ((1 << 256) - 1, 1),
        (NULL_ID, (1 << 128) - 1),
        ((1 << 256) - 1, (1 << 256) - 1),
    ],
)
def test_native_partition_carries_match_exact_uint256_arithmetic(left, right):
    expected = (left + right) % 2**256
    before, after = FingerprintState(CONTEXT, NULL_ID, 1, left), FingerprintState(
        CONTEXT, NULL_ID, 2, right
    )
    actual = merge(before, after)
    assert actual.total == expected
    assert actual.count == 3
    limbs = [left >> shift & NULL_ID for shift in range(0, 256, 64)]
    kernels.add256(limbs, [right >> shift & NULL_ID for shift in range(0, 256, 64)])
    assert limbs == [expected >> shift & NULL_ID for shift in range(0, 256, 64)]
    assert before.total == left and after.total == right
    assert _runtime()[4].nopython_signatures


@pytest.mark.parametrize("failure", ["count", "context", "ordered_gap"])
def test_partition_metadata_rejects_incompatible_or_overflowing_states_before_native_entry(
    monkeypatch, failure
):
    left = FingerprintState(CONTEXT, NULL_ID, 1, 0)
    right = FingerprintState(CONTEXT, NULL_ID, 1, 0)
    if failure == "count":
        left = replace(left, count=NULL_ID)
        error, message = OverflowError, "count"
    elif failure == "context":
        right = replace(right, context=replace(CONTEXT, schema_id="f" * 64))
        error, message = ValueError, "incompatible"
    else:
        ordered = replace(CONTEXT, mode=Mode.ORDERED)
        left, right = FingerprintState(ordered, 0, 1, 0), FingerprintState(
            ordered, 2, 1, 0
        )
        error, message = ValueError, "adjacent"

    def forbidden():
        raise AssertionError("Native merge must follow metadata validation")

    monkeypatch.setattr("pipewhy.fingerprint.cpu._runtime", forbidden)
    with pytest.raises(error, match=message):
        merge(left, right)


def test_count_at_uint64_limit_and_empty_partition_are_exact():
    maximum = FingerprintState(CONTEXT, NULL_ID, NULL_ID, 7)
    empty = FingerprintState.empty(CONTEXT)
    assert merge(maximum, empty) == maximum
    assert merge(empty, maximum) == maximum


def test_seeded_native_carries_match_wide_integer_oracle():
    generator = random.Random(256)
    for _ in range(128):
        left, right = generator.getrandbits(256), generator.getrandbits(256)
        actual = merge(
            FingerprintState(CONTEXT, NULL_ID, 1, left),
            FingerprintState(CONTEXT, NULL_ID, 1, right),
        )
        assert actual.total == (left + right) % 2**256
        assert actual.count == 2


def test_malformed_second_record_cannot_return_partial_success(monkeypatch):
    record = encode_record([(0, 42)])
    pool, offsets, lengths = _batch([record, record])
    pool[offsets[1]] = 99

    def forbidden():
        raise AssertionError("All records must validate before native entry")

    monkeypatch.setattr("pipewhy.fingerprint.cpu._runtime", forbidden)
    with pytest.raises(ValueError, match="header"):
        fingerprint_batch(pool, offsets, lengths, CONTEXT)


@pytest.mark.parametrize("mode", [Mode.MULTISET, Mode.ORDERED])
@pytest.mark.parametrize("partitions", [2, 3, 7, 200])
def test_parallel_private_partitions_match_reference(mode, partitions):
    context = replace(CONTEXT, mode=mode)
    records = [encode_record([(0, value % 7)]) for value in range(33)]
    start = NULL_ID - len(records) if mode is Mode.ORDERED else 0
    batch = _batch(records)
    expected = fingerprint(records, context, start=start)
    assert (
        fingerprint_batch(*batch, context, start=start, partitions=partitions)
        == expected
    )
    assert _runtime()[5].nopython_signatures
    assert _runtime()[5].targetoptions["parallel"] is True


def test_parallel_python_form_assigns_each_partition_once_without_shared_state():
    records = [encode_record([(0, value)]) for value in range(5)]
    pool, offsets, lengths = _batch(records)
    boundaries = [0, 2, 2, 5]
    positions = [100, 102, 102]
    totals = [[0] * 4 for _ in range(3)]
    context = replace(CONTEXT, mode=Mode.ORDERED)
    _runtime()[5].py_func(
        context.header,
        pool,
        offsets,
        lengths,
        boundaries,
        positions,
        True,
        totals,
        [[0] * 41 for _ in range(3)],
        IV,
    )
    for index, (left, right) in enumerate(((0, 2), (2, 2), (2, 5))):
        expected = fingerprint(records[left:right], context, start=100 + left)
        assert totals[index] == expected.words[4:].tolist()


@pytest.mark.parametrize("invalid", [0, -1, True, 1.5, "2"])
def test_invalid_partition_counts_fail_before_cpu_entry(invalid, monkeypatch):
    def forbidden():
        raise AssertionError("Partition configuration must validate first")

    monkeypatch.setattr("pipewhy.fingerprint.cpu._runtime", forbidden)
    with pytest.raises(ValueError, match="partitions"):
        fingerprint_batch(
            array("Q"), array("Q"), array("Q"), CONTEXT, partitions=invalid
        )


@pytest.mark.parametrize("size", [0, 1])
def test_parallel_request_for_small_batch_keeps_identity_and_single_record(size):
    records = [encode_record([(0, 42)])] * size
    assert fingerprint_batch(*_batch(records), CONTEXT, partitions=4) == fingerprint(
        records, CONTEXT
    )


def test_unaligned_word_offset_and_length_buffers_are_safe_in_parallel():
    records = [encode_record([(0, value)]) for value in range(7)]
    buffers = tuple(
        memoryview(b"x" + values.tobytes())[1:].cast("Q") for values in _batch(records)
    )
    assert fingerprint_batch(*buffers, CONTEXT, partitions=3) == fingerprint(
        records, CONTEXT
    )


def test_parallel_results_are_invariant_across_available_thread_counts():
    from numba import get_num_threads, set_num_threads

    records = [encode_record([(0, value)]) for value in range(41)]
    batch = _batch(records)
    expected = fingerprint(records, CONTEXT)
    previous = get_num_threads()
    try:
        for count in sorted({1, min(2, previous), min(4, previous)}):
            set_num_threads(count)
            assert fingerprint_batch(*batch, CONTEXT, partitions=7) == expected
    finally:
        set_num_threads(previous)
