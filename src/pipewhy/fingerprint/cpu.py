"""Optional native CPU contributions over validated flat C2 record batches."""

from array import array
from collections.abc import Buffer, Iterable
from functools import cache

from pipewhy.fingerprint import _cpu_kernels as kernels
from pipewhy.fingerprint.batches import validated_inputs as _validated
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import (
    RecordBatch,
    uint64_words as _words,
    validate_batch_limits,
)

IV = (
    0x6A09E667F3BCC908,
    0xBB67AE8584CAA73B,
    0x3C6EF372FE94F82B,
    0xA54FF53A5F1D36F1,
    0x510E527FADE682D1,
    0x9B05688C2B3E6C1F,
    0x1F83D9ABFB41BD6B,
    0x5BE0CD19137E2179,
)


def _positive_integer(value, label):
    if type(value) is not int or value < 1:
        raise ValueError(f"{label} must be a positive integer")


@cache
def _runtime():
    try:
        import numpy as np
        from numba import njit, prange
        from numba.extending import register_jitable
    except ModuleNotFoundError as error:
        if error.name not in ("numpy", "numba"):
            raise
        raise ImportError(
            "Native CPU fingerprints require the pipewhy[cpu] extra"
        ) from error
    for function in (
        kernels.add64,
        kernels.rotate_right,
        kernels.mix,
        kernels.compress,
        kernels.message_byte,
        kernels.hash_record,
        kernels.add256,
        kernels.accumulate,
    ):
        register_jitable(function)
    accumulate = kernels.accumulate

    def parallel_accumulate(
        header,
        words,
        offsets,
        lengths,
        boundaries,
        positions,
        ordered,
        totals,
        workspaces,
        iv,
    ):
        for partition in prange(len(positions)):
            left, right = boundaries[partition], boundaries[partition + 1]
            accumulate(
                header,
                words,
                offsets[left:right],
                lengths[left:right],
                positions[partition],
                ordered,
                totals[partition],
                workspaces[partition],
                iv,
            )

    return (
        np,
        njit(kernels.hash_record, nogil=True),
        njit(kernels.mix, nogil=True),
        njit(kernels.accumulate, nogil=True),
        njit(kernels.add256, nogil=True),
        njit(parallel_accumulate, nogil=True, parallel=True),
    )


def _aligned_words(source):
    np = _runtime()[0]
    native = np.frombuffer(source, dtype=np.uint64)
    return native if native.flags.aligned else native.copy()


def _native_inputs(pool, context):
    np = _runtime()[0]
    native_words = _aligned_words(pool)
    header = np.frombuffer(context.header, dtype=np.uint8)
    iv = np.array(IV, dtype=np.uint64)
    return np, native_words, header, iv


def record_contributions(
    words: Buffer,
    offsets: Buffer,
    lengths: Buffer,
    context: FingerprintContext,
    *,
    start: int = 0,
) -> array[int]:
    """Return four little-endian digest limbs per record, preserving input order."""
    pool, starts, sizes = _validated(words, offsets, lengths, context, start=start)
    np, native_words, header, iv = _native_inputs(pool, context)
    hash_record = _runtime()[1]
    workspace = np.empty(40, dtype=np.uint64)
    state, lanes, message = workspace[:8], workspace[8:24], workspace[24:40]
    result = array("Q")
    for index, (offset, length) in enumerate(zip(starts, sizes, strict=True)):
        hash_record(
            header,
            native_words,
            offset,
            length,
            np.uint64(start + index),
            context.mode is Mode.ORDERED,
            state,
            lanes,
            message,
            iv,
        )
        result.extend(map(int, state[:4]))
    return result


def fingerprint_batch(
    words: Buffer,
    offsets: Buffer,
    lengths: Buffer,
    context: FingerprintContext,
    *,
    start: int = 0,
    partitions: int = 1,
) -> FingerprintState:
    """Hash one flat batch with private workspaces and deterministic partition reduction."""
    _positive_integer(partitions, "CPU partitions")
    pool, starts, sizes = _validated(words, offsets, lengths, context, start=start)
    np, native_words, header, iv = _native_inputs(pool, context)
    total = np.zeros(4, dtype=np.uint64)
    offsets_array, lengths_array = (
        _aligned_words(starts),
        _aligned_words(sizes),
    )
    # One workspace per partition bounds memory independently of record lengths.
    count = min(partitions, max(1, len(starts)))
    if count > 1:
        boundaries = np.array(
            [index * len(starts) // count for index in range(count + 1)], dtype=np.int64
        )
        positions = np.array(
            [start + int(index) for index in boundaries[:-1]], dtype=np.uint64
        )
        totals = np.zeros((count, 4), dtype=np.uint64)
        _runtime()[5](
            header,
            native_words,
            offsets_array,
            lengths_array,
            boundaries,
            positions,
            context.mode is Mode.ORDERED,
            totals,
            np.empty((count, 41), dtype=np.uint64),
            iv,
        )
        for partition in range(count):
            _runtime()[4](total, totals[partition])
    else:
        _runtime()[3](
            header,
            native_words,
            offsets_array,
            lengths_array,
            np.uint64(start),
            context.mode is Mode.ORDERED,
            total,
            np.empty(41, dtype=np.uint64),
            iv,
        )
    return _state(context, start, len(starts), total)


def _state(context, start, count, limbs):
    total = sum(int(limb) << (64 * index) for index, limb in enumerate(limbs))
    return FingerprintState(
        context, start if context.mode is Mode.ORDERED else NULL_ID, count, total
    )


def merge(left: FingerprintState, right: FingerprintState) -> FingerprintState:
    """Combine compatible counted partitions using the native carry operator."""
    count = left._merge_count(right)
    np = _runtime()[0]
    total = np.frombuffer(left.words, dtype=np.uint64)[4:].copy()
    _runtime()[4](total, np.frombuffer(right.words, dtype=np.uint64)[4:])
    return _state(left.context, left.start, count, total)


def fingerprint_batches(
    batches: Iterable[RecordBatch],
    context: FingerprintContext,
    *,
    start: int = 0,
    partitions: int = 1,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> FingerprintState:
    """Consume bounded flat batches once; return a state only after full success."""
    _positive_integer(partitions, "CPU partitions")
    validate_batch_limits(record_limit, word_limit)
    empty = array("Q")
    _validated(empty, empty, empty, context, start=start)
    _runtime()
    state = FingerprintState.empty(context, start=start)
    for batch in batches:
        if not isinstance(batch, RecordBatch):
            raise TypeError("CPU streams require RecordBatch entries")
        if batch.profile_id != context.profile_id:
            raise ValueError("CPU batch normalization profile is incompatible")
        if len(_words(batch.words)) > word_limit:
            raise ValueError("CPU batch exceeds word_limit")
        if len(_words(batch.offsets)) > record_limit:
            raise ValueError("CPU batch exceeds record_limit")
        position = state.start + state.count if context.mode is Mode.ORDERED else 0
        partial = fingerprint_batch(
            batch.words,
            batch.offsets,
            batch.lengths,
            context,
            start=position,
            partitions=partitions,
        )
        state = merge(state, partial)
    return state
