from array import array
from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def batches_for(records, profile_id, size):
    for start in range(0, len(records), size):
        pool, offsets, lengths = array("Q"), array("Q"), array("Q")
        for record in records[start : start + size]:
            offsets.append(len(pool))
            lengths.append(len(record.words))
            pool.extend(record.words)
        yield RecordBatch(profile_id, pool, offsets, lengths)


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("batch_size", [1, 2, 7])
def test_bounded_stream_preserves_profile_and_global_order_across_partitions(
    simulation, mode, profile, batch_size
):
    context = FingerprintContext(
        sha256(b"GPU bounded stream").hexdigest(), profile.identity, mode
    )
    records = [
        encode_record([(0, row % 2), (1, -0.0), (2, b"\x00\xff")], profile=profile)
        for row in range(7)
    ]
    start = 2**64 - 8 if mode is Mode.ORDERED else 0
    batches = list(batches_for(records, profile.identity, batch_size))
    parts = []
    for index, batch in enumerate(batches):
        position = start + index * batch_size if mode is Mode.ORDERED else 0
        parts.append(
            backend.fingerprint_batch_from_host(
                batch, context, start=position, threads=2
            )
        )
    result = backend.fingerprint_batches_from_host(
        iter(batches), context, start=start, threads=2
    )
    assert result.value == fingerprint(records, context, start=start)
    assert result.transfers == backend.TransferCounts(
        sum(part.transfers.host_to_device_bytes for part in parts),
        len(parts) * 32,
        sum(part.transfers.device_buffer_bytes for part in parts),
    )


def test_stream_finishes_and_synchronizes_each_batch_before_requesting_next(
    simulation, monkeypatch
):
    context = FingerprintContext(sha256(b"GPU stream sequencing").hexdigest())
    records = [encode_record([(0, row)]) for row in range(3)]
    completed = []
    original = backend.fingerprint_batch_from_host

    def execute(batch, *arguments, **options):
        result = original(batch, *arguments, **options)
        completed.append(result)
        return result

    monkeypatch.setattr(backend, "fingerprint_batch_from_host", execute)

    def source():
        for index, batch in enumerate(batches_for(records, context.profile_id, 1)):
            assert len(completed) == index
            yield batch
        assert len(completed) == 3

    result = backend.fingerprint_batches_from_host(source(), context, threads=2)
    assert result.value == fingerprint(records, context)


@pytest.mark.parametrize("mode", list(Mode))
def test_empty_stream_requires_runtime_but_requests_no_payload_transfers(
    simulation, monkeypatch, mode
):
    context = FingerprintContext(sha256(b"empty GPU stream").hexdigest(), mode=mode)
    calls = []

    def runtime():
        calls.append("readiness")
        return simulation

    monkeypatch.setattr(backend, "_runtime", runtime)
    start = NULL_ID if mode is Mode.ORDERED else 0
    result = backend.fingerprint_batches_from_host(iter(()), context, start=start)
    assert calls == ["readiness"]
    assert result.value == FingerprintState.empty(context, start=start)
    assert result.transfers == backend.TransferCounts(0, 0, 0)


def test_unavailable_empty_stream_fails_instead_of_claiming_cuda(monkeypatch):
    def missing():
        raise ImportError("missing qualified CUDA extra")

    monkeypatch.setattr(backend, "_runtime", missing)
    context = FingerprintContext(sha256(b"unavailable GPU stream").hexdigest())
    with pytest.raises(ImportError, match="qualified CUDA extra"):
        backend.fingerprint_batches_from_host((), context)


@pytest.mark.parametrize("failure", ["source", "profile", "limit", "type", "range"])
def test_bad_later_batch_or_source_never_returns_successful_partial_stream(
    simulation, failure
):
    context = FingerprintContext(sha256(b"failed GPU stream").hexdigest())
    records = [encode_record([(0, row)]) for row in range(2)]
    first, second = list(batches_for(records, context.profile_id, 1))
    options = {"threads": 2}
    if failure == "profile":
        second = second._replace(profile_id="0" * 64)
    elif failure == "limit":
        second = second._replace(words=second.words * 2)
        options["word_limit"] = len(first.words)
    elif failure == "type":
        second = None
    elif failure == "range":
        context = replace(context, mode=Mode.ORDERED)
        options["start"] = 2**64 - 2

    def source():
        yield first
        if failure == "source":
            raise OSError("source disconnected")
        yield second

    error = {"source": OSError, "type": TypeError, "range": OverflowError}.get(
        failure, ValueError
    )
    with pytest.raises(error):
        backend.fingerprint_batches_from_host(source(), context, **options)


@pytest.mark.parametrize(
    "options", [{"threads": 3}, {"record_limit": 0}, {"word_limit": 0}, {"start": 1}]
)
def test_invalid_stream_options_fail_before_runtime_or_source(monkeypatch, options):
    def forbidden(*arguments):
        raise AssertionError("Invalid options entered runtime/source")

    monkeypatch.setattr(backend, "_runtime", forbidden)
    context = FingerprintContext(sha256(b"invalid stream options").hexdigest())

    class Source:
        def __iter__(self):
            return forbidden()

    with pytest.raises(ValueError):
        backend.fingerprint_batches_from_host(Source(), context, **options)


@pytest.mark.parametrize("mode", list(Mode))
def test_empty_batches_preserve_ordered_positions_and_account_for_context_uploads(
    simulation, mode
):
    context = FingerprintContext(
        sha256(b"empty stream partitions").hexdigest(), mode=mode
    )
    record = encode_record([(0, 42)])
    empty = array("Q")
    empty_batch = RecordBatch(context.profile_id, empty, empty, empty)
    batch = next(batches_for([record], context.profile_id, 1))
    start = 2**64 - 2 if mode is Mode.ORDERED else 0
    result = backend.fingerprint_batches_from_host(
        iter((empty_batch, batch, empty_batch)), context, start=start, threads=2
    )
    assert result.value == fingerprint([record], context, start=start)
    assert (
        result.transfers.host_to_device_bytes
        == 3 * (len(context.header) + 64) + len(record.words) * 8 + 16
    )
    assert result.transfers.device_to_host_bytes == 32
