"""Shared host framing, context and ordered-range validation before native entry."""

from collections.abc import Buffer

from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import batch_views


def validated_inputs(
    words: Buffer,
    offsets: Buffer,
    lengths: Buffer,
    context: FingerprintContext,
    *,
    start: int = 0,
) -> tuple[memoryview, memoryview, memoryview]:
    pool, starts, sizes = batch_views(words, offsets, lengths)
    if type(context) is not FingerprintContext:
        raise TypeError("Fingerprint records require a fingerprint context")
    ordered = context.mode is Mode.ORDERED
    if type(start) is not int or start < 0 or (not ordered and start != 0):
        raise ValueError(
            "Fingerprint start must be nonnegative and zero in multiset mode"
        )
    if start + len(starts) > NULL_ID:
        raise OverflowError("Fingerprint ordered range exceeds uint64")
    return pool, starts, sizes
