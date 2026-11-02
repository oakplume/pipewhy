from array import array
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
from random import Random
import re
import warnings

import numpy as np
import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record

pytestmark = pytest.mark.cuda


@pytest.fixture(scope="module")
def real_runtime():
    assert not getattr(import_module("numba").config, "ENABLE_CUDASIM")
    return backend._runtime()


@pytest.mark.parametrize("count", [1, 2, 3, 31, 32, 33, 255, 256, 257, 513, 65536])
@pytest.mark.parametrize("threads", [2, 32, 256])
def test_real_carry_chains_partial_blocks_and_recursive_reductions(
    real_runtime, count, threads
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
    output = real_runtime.cuda.to_device(words)
    owners = [output]
    with warnings.catch_warnings(record=True) as diagnostics:
        warnings.simplefilter("always")
        while len(output) > 4:
            blocks = (len(output) // 4 + threads - 1) // threads
            partial = real_runtime.cuda.device_array(blocks * 4, dtype=np.uint64)
            owners.append(partial)
            real_runtime.reduction[blocks, threads](output, partial)
            output = partial
        real_runtime.cuda.synchronize()
    assert all(
        isinstance(item.message, real_runtime.performance_warning)
        and re.search(
            r"Grid size \d+ will likely result in GPU under-utilization",
            str(item.message),
        )
        for item in diagnostics
    )
    actual = sum(
        int(limb) << (64 * index) for index, limb in enumerate(output.copy_to_host())
    )
    assert actual == sum(values) % 2**256


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("threads", [1, 32, 256])
@pytest.mark.parametrize("count", [0, 1, 3, 31, 32, 33, 257, 513])
def test_real_hash_and_reduce_preserve_reference_state_and_transfer_bounds(
    real_runtime, mode, threads, count
):
    context = FingerprintContext(
        sha256(b"real GPU counted batches").hexdigest(), mode=mode
    )
    records = [
        encode_record([(0, row % 7), (1, bytes(range(129)))]) for row in range(count)
    ]
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    batch = RecordBatch(context.profile_id, pool, offsets, lengths)
    start = 2**64 - 1 - count if mode is Mode.ORDERED else 0
    with warnings.catch_warnings(record=True) as diagnostics:
        warnings.simplefilter("always")
        result = backend.fingerprint_batch_from_host(
            batch, context, start=start, threads=threads
        )
    assert not diagnostics, [str(item.message) for item in diagnostics]
    assert result.value == fingerprint(records, context, start=start)
    upload_bytes = len(context.header) + 64 + len(pool) * 8 + count * 16
    allocated_bytes = count * 32
    remaining = count
    while remaining > 1:
        remaining = (remaining + max(2, threads) - 1) // max(2, threads)
        allocated_bytes += remaining * 32
    assert result.transfers == backend.TransferCounts(
        upload_bytes, 32 if count else 0, upload_bytes + allocated_bytes
    )


def test_real_reduction_matches_saved_independent_thin_slice_states(real_runtime):
    golden = json.loads(
        (Path(__file__).parents[1] / "fixtures/thin_slice_oracle.json").read_bytes()
    )
    for group in golden["groups"].values():
        context = FingerprintContext(
            golden["context"]["schema_id"], golden["context"]["profile_id"]
        )
        pool, offsets, lengths = array("Q"), array("Q"), array("Q")
        for words in group["records"]:
            offsets.append(len(pool))
            lengths.append(len(words))
            pool.extend(map(int, words))
        result = backend.fingerprint_batch_from_host(
            RecordBatch(context.profile_id, pool, offsets, lengths), context, threads=2
        )
        assert list(map(str, result.value.words)) == group["fingerprint_words"]
