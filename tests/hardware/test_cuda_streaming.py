from array import array
from hashlib import sha256

import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.cuda import (
    TransferCounts,
    fingerprint_batch_from_host,
    fingerprint_batches_from_host,
)
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

pytestmark = pytest.mark.cuda


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("size", [1, 2, 7])
def test_real_gpu_stream_matches_reference_and_batch_transfer_receipts(
    mode, profile, size
):
    context = FingerprintContext(
        sha256(b"installed CUDA stream").hexdigest(), profile.identity, mode
    )
    records = [
        encode_record([(0, row % 2), (1, bytes(range(129)))], profile=profile)
        for row in range(7)
    ]
    batches = []
    for begin in range(0, len(records), size):
        pool, offsets, lengths = array("Q"), array("Q"), array("Q")
        for record in records[begin : begin + size]:
            offsets.append(len(pool))
            lengths.append(len(record.words))
            pool.extend(record.words)
        batches.append(RecordBatch(context.profile_id, pool, offsets, lengths))
    start = 2**64 - 8 if mode is Mode.ORDERED else 0
    parts = [
        fingerprint_batch_from_host(
            batch,
            context,
            start=start + index * size if mode is Mode.ORDERED else 0,
            threads=32,
        )
        for index, batch in enumerate(batches)
    ]
    result = fingerprint_batches_from_host(
        iter(batches), context, start=start, threads=32
    )
    assert result.value == fingerprint(records, context, start=start)
    assert result.transfers == TransferCounts(
        sum(part.transfers.host_to_device_bytes for part in parts),
        len(parts) * 32,
        sum(part.transfers.device_buffer_bytes for part in parts),
    )


@pytest.mark.parametrize("mode", list(Mode))
def test_real_empty_stream_checks_actual_readiness_without_transfers(mode):
    context = FingerprintContext(sha256(b"real empty stream").hexdigest(), mode=mode)
    result = fingerprint_batches_from_host(iter(()), context)
    assert result.value == FingerprintState.empty(context)
    assert result.transfers == TransferCounts(0, 0, 0)


def test_real_source_failure_propagates_after_a_completed_gpu_batch():
    context = FingerprintContext(sha256(b"real failing GPU stream").hexdigest())
    record = encode_record([(0, "retained")])
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
    )

    def source():
        yield batch
        raise OSError("source read failed after first batch")

    with pytest.raises(OSError, match="source read failed after first batch"):
        fingerprint_batches_from_host(source(), context)


def test_injected_allocation_failure_synchronizes_real_launched_work(monkeypatch):
    context = FingerprintContext(sha256(b"real CUDA recovery sync").hexdigest())
    record = encode_record([(0, "synchronized on failure")])
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0] * 3),
        array("Q", [len(record.words)] * 3),
    )
    runtime = backend._runtime()
    original_allocate, original_sync = (
        runtime.cuda.device_array,
        runtime.cuda.synchronize,
    )
    allocations = synchronizations = 0
    failure = MemoryError("injected partial allocation failure after real launch")

    def allocate(*arguments, **options):
        nonlocal allocations
        allocations += 1
        if allocations == 2:
            raise failure
        return original_allocate(*arguments, **options)

    def synchronize():
        nonlocal synchronizations
        synchronizations += 1
        original_sync()

    with monkeypatch.context() as patched:
        patched.setattr(runtime.cuda, "device_array", allocate)
        patched.setattr(runtime.cuda, "synchronize", synchronize)
        with pytest.raises(RuntimeError, match="injected partial allocation") as caught:
            fingerprint_batch_from_host(batch, context, threads=2)
        assert caught.value.__cause__ is failure
        assert synchronizations == 1
    assert fingerprint_batch_from_host(batch, context, threads=2).value == fingerprint(
        [record] * 3, context
    )
