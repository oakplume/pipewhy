from array import array
from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.fingerprint import cpu
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import encode_record

CONTEXT = FingerprintContext(sha256(b"field 0 uint64").hexdigest())


def _batch(records, profile=CONTEXT.profile_id):
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    return cpu.RecordBatch(profile, pool, offsets, lengths)


@pytest.mark.parametrize("mode", [Mode.MULTISET, Mode.ORDERED])
@pytest.mark.parametrize("batch_size", [1, 2, 7, 100])
def test_bounded_stream_matches_reference_across_chunks_and_empty_batches(
    mode, batch_size
):
    context = replace(CONTEXT, mode=mode)
    records = [encode_record([(0, value % 5)]) for value in range(31)]
    start = NULL_ID - len(records) if mode is Mode.ORDERED else 0

    def batches():
        yield _batch([])
        for index in range(0, len(records), batch_size):
            yield _batch(records[index : index + batch_size])
        yield _batch([])

    assert cpu.fingerprint_batches(
        batches(), context, start=start, partitions=3, record_limit=100, word_limit=1000
    ) == fingerprint(records, context, start=start)


def test_stream_finishes_each_batch_before_requesting_the_next(monkeypatch):
    records = [encode_record([(0, value)]) for value in range(5)]
    completed = []
    original = cpu.fingerprint_batch

    def process(*args, **kwargs):
        result = original(*args, **kwargs)
        completed.append(result.count)
        return result

    monkeypatch.setattr(cpu, "fingerprint_batch", process)

    def batches():
        for index, record in enumerate(records):
            assert len(completed) == index
            yield _batch([record])

    assert cpu.fingerprint_batches(batches(), CONTEXT) == fingerprint(records, CONTEXT)
    assert completed == [1] * 5


@pytest.mark.parametrize(
    "failure",
    ["profile", "word_limit", "record_limit", "entry", "frame", "source_error"],
)
def test_bad_later_batch_or_source_failure_cannot_return_a_successful_aggregate(
    failure,
):
    record = encode_record([(0, 42)])

    def batches():
        yield _batch([record])
        if failure == "source_error":
            raise OSError("Source unavailable after first batch")
        if failure == "entry":
            yield None
        elif failure == "profile":
            yield _batch([record], profile="e" * 64)
        elif failure == "word_limit":
            yield cpu.RecordBatch(
                CONTEXT.profile_id, array("Q", [1] * 15), array("Q"), array("Q")
            )
        elif failure == "record_limit":
            yield _batch([encode_record([])] * 3)
        elif failure == "frame":
            yield cpu.RecordBatch(
                CONTEXT.profile_id, array("Q", [99]), array("Q", [0]), array("Q", [1])
            )

    error = (
        OSError
        if failure == "source_error"
        else TypeError if failure == "entry" else ValueError
    )
    with pytest.raises(error):
        cpu.fingerprint_batches(batches(), CONTEXT, word_limit=14, record_limit=2)


@pytest.mark.parametrize("name", ["partitions", "record_limit", "word_limit"])
@pytest.mark.parametrize("invalid", [0, -1, True, 1.5, "1"])
def test_bad_stream_limits_fail_before_loading_cpu_or_consuming_the_source(
    name, invalid, monkeypatch
):
    def forbidden():
        raise AssertionError("Invalid configuration must fail before loading CPU")

    monkeypatch.setattr(cpu, "_runtime", forbidden)
    with pytest.raises(ValueError, match=name):
        cpu.fingerprint_batches(iter(()), CONTEXT, **{name: invalid})


@pytest.mark.parametrize("mode", [Mode.MULTISET, Mode.ORDERED])
def test_empty_stream_retains_identity_and_original_ordered_start(mode):
    context = replace(CONTEXT, mode=mode)
    start = NULL_ID if mode is Mode.ORDERED else 0
    assert cpu.fingerprint_batches(iter(()), context, start=start) == fingerprint(
        [], context, start=start
    )


def test_ordered_stream_overflow_does_not_reset_the_next_batch_position():
    record = encode_record([(0, 42)])
    with pytest.raises(OverflowError, match="range"):
        cpu.fingerprint_batches(
            iter([_batch([record] * 2), _batch([record] * 2)]),
            replace(CONTEXT, mode=Mode.ORDERED),
            start=NULL_ID - 3,
        )
