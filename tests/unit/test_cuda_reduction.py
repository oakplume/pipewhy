from array import array
from hashlib import sha256
from random import Random
import weakref

import numpy as np
import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record


@pytest.mark.parametrize("count", [1, 2, 3, 7, 8, 9, 31, 33])
@pytest.mark.parametrize("threads", [2, 8])
def test_simulated_block_and_recursive_reduction_match_independent_integer_sum(
    simulation, count, threads
):
    random = Random(132971 + count)
    values = [random.getrandbits(256) for _ in range(count)]
    values[0] = 2**256 - 1
    if count > 1:
        values[1] = 1
    words = np.array(
        [value >> (limb * 64) & (2**64 - 1) for value in values for limb in range(4)],
        dtype=np.uint64,
    )
    output = simulation.cuda.to_device(words)
    while len(output) > 4:
        blocks = (len(output) // 4 + threads - 1) // threads
        partial = simulation.cuda.device_array(blocks * 4, dtype=np.uint64)
        simulation.reduction[blocks, threads](output, partial)
        output = partial
    actual = sum(
        int(limb) << (64 * index) for index, limb in enumerate(output.copy_to_host())
    )
    assert actual == sum(values) % 2**256


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("threads", [1, 2, 8, 32])
@pytest.mark.parametrize("count", [0, 1, 3, 9])
def test_public_aggregate_preserves_count_and_positions_and_downloads_only_sum(
    simulation, monkeypatch, mode, threads, count
):
    context = FingerprintContext(
        sha256(b"GPU counted reduction").hexdigest(), mode=mode
    )
    records = [encode_record([(0, row % 3), (1, b"\x00\xff")]) for row in range(count)]
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    batch = RecordBatch(context.profile_id, pool, offsets, lengths)
    start = 2**64 - 1 - count if mode is Mode.ORDERED else 0
    uploads, allocations = [], []
    original_upload, original_allocate = (
        simulation.cuda.to_device,
        simulation.cuda.device_array,
    )

    def upload(value):
        uploads.append(value.nbytes)
        return original_upload(value)

    def allocate(*arguments, **options):
        value = original_allocate(*arguments, **options)
        allocations.append(value.nbytes)
        return value

    monkeypatch.setattr(simulation.cuda, "to_device", upload)
    monkeypatch.setattr(simulation.cuda, "device_array", allocate)
    result = backend.fingerprint_batch_from_host(
        batch, context, start=start, threads=threads
    )
    assert result.value == fingerprint(records, context, start=start)
    assert result.transfers == backend.TransferCounts(
        sum(uploads), 32 if count else 0, sum(uploads) + sum(allocations)
    )
    expected_allocations = [count * 32]
    remaining = count
    while remaining > 1:
        remaining = (remaining + max(2, threads) - 1) // max(2, threads)
        expected_allocations.append(remaining * 32)
    assert allocations == expected_allocations


@pytest.mark.parametrize("stage", ["partial-allocation", "reduction-launch"])
def test_reduction_failure_does_not_return_successful_partial_state(
    simulation, monkeypatch, stage
):
    context = FingerprintContext(sha256(b"failed reduction").hexdigest())
    record = encode_record([(0, "duplicate")])
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0, 0, 0]),
        array("Q", [len(record.words)] * 3),
    )
    failure = (
        MemoryError("partial allocation")
        if stage == "partial-allocation"
        else RuntimeError("reduction launch")
    )
    if stage == "partial-allocation":
        original = simulation.cuda.device_array
        calls = 0

        def allocate(*arguments, **options):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise failure
            return original(*arguments, **options)

        monkeypatch.setattr(simulation.cuda, "device_array", allocate)
    else:

        class BrokenReduction:
            def __getitem__(self, configuration):
                def launch(*arguments):
                    raise failure

                return launch

        monkeypatch.setattr(
            backend,
            "_runtime",
            lambda: simulation._replace(reduction=BrokenReduction()),
        )
    with pytest.raises(
        RuntimeError, match="CUDA fingerprint execution failed"
    ) as caught:
        backend.fingerprint_batch_from_host(batch, context, threads=2)
    assert caught.value.__cause__ is failure


def test_inputs_and_all_reduction_buffers_stay_owned_until_synchronization(
    simulation, monkeypatch
):
    context = FingerprintContext(sha256(b"GPU buffer ownership").hexdigest())
    record = encode_record([(0, 2**64 - 1)])
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0] * 9),
        array("Q", [len(record.words)] * 9),
    )
    owners, downloads = [], []
    synchronized = False
    original_upload = simulation.cuda.to_device
    original_allocate = simulation.cuda.device_array
    original_sync = simulation.cuda.synchronize
    array_type = type(original_allocate(0, dtype=np.uint64))
    original_download = array_type.copy_to_host

    def upload(value):
        result = original_upload(value)
        owners.append(weakref.ref(result))
        return result

    def allocate(*arguments, **options):
        result = original_allocate(*arguments, **options)
        owners.append(weakref.ref(result))
        return result

    def synchronize():
        nonlocal synchronized
        assert (
            len(owners) == 10
        )  # Five inputs, record output and four reduction levels.
        assert all(owner() is not None for owner in owners)
        original_sync()
        synchronized = True

    def download(self, *arguments, **options):
        assert synchronized
        downloads.append(self.nbytes)
        return original_download(self, *arguments, **options)

    monkeypatch.setattr(simulation.cuda, "to_device", upload)
    monkeypatch.setattr(simulation.cuda, "device_array", allocate)
    monkeypatch.setattr(simulation.cuda, "synchronize", synchronize)
    monkeypatch.setattr(array_type, "copy_to_host", download)
    result = backend.fingerprint_batch_from_host(batch, context, threads=2)
    assert result.value == fingerprint([record] * 9, context)
    assert downloads == [32]
