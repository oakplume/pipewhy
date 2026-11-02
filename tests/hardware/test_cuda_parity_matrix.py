from array import array
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import blake2b, sha256
import struct

import pytest

from pipewhy.fingerprint.cpu import fingerprint_batch
from pipewhy.fingerprint.cuda import fingerprint_batches_from_host
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING

pytestmark = pytest.mark.cuda


def records_for(profile):
    values = (
        MISSING,
        None,
        False,
        True,
        -(2**63),
        -1,
        0,
        2**63 - 1,
        2**64 - 1,
        0.0,
        -0.0,
        float("inf"),
        float("-inf"),
        struct.unpack("<d", (0x7FF8000000000001).to_bytes(8, "little"))[0],
        struct.unpack("<d", (0x7FF8000000000042).to_bytes(8, "little"))[0],
        Decimal("1.00"),
        Decimal("1.0"),
        Decimal("-0.00"),
        "e\u0301",
        "\u00e9",
        "",
        b"",
        b"\x00\xff",
        bytes(range(256)),
        datetime(2026, 10, 30, 12, tzinfo=timezone.utc),
        datetime(2026, 10, 30, 14, tzinfo=timezone(timedelta(hours=2))),
        None,
        b"\x00\xff",
    )
    return [encode_record([(0, value)], profile=profile) for value in values]


def batches_for(records, profile_id, size):
    for begin in range(0, len(records), size):
        pool, offsets, lengths = array("Q"), array("Q"), array("Q")
        for record in records[begin : begin + size]:
            offsets.append(len(pool))
            lengths.append(len(record.words))
            pool.extend(record.words)
        yield RecordBatch(profile_id, pool, offsets, lengths)


def independent_state_words(records, context, start):
    total = 0
    for index, record in enumerate(records):
        position = (
            (start + index).to_bytes(8, "little")
            if context.mode is Mode.ORDERED
            else b""
        )
        digest = blake2b(
            context.header + position + record.words.tobytes(),
            digest_size=32,
            person=b"PipeWhyRecordV1",
        ).digest()
        total = (total + int.from_bytes(digest, "little")) % 2**256
    return [
        1,
        int(context.mode is Mode.ORDERED),
        start if context.mode is Mode.ORDERED else NULL_ID,
        len(records),
        *(total >> shift & NULL_ID for shift in range(0, 256, 64)),
    ]


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("threads", [1, 32, 256])
@pytest.mark.parametrize("batch_size", [1, 2, 7])
def test_real_typed_profiles_reordering_and_partition_shapes_match_independent_c3(
    profile, mode, threads, batch_size
):
    context = FingerprintContext(
        sha256(b"GPU typed/order matrix field0").hexdigest(), profile.identity, mode
    )
    records = records_for(profile)
    start = NULL_ID - len(records) if mode is Mode.ORDERED else 0
    original = independent_state_words(records, context, start)
    reordered = independent_state_words(records[::-1], context, start)
    assert (original == reordered) == (mode is Mode.MULTISET)
    for ordering, expected in ((records, original), (records[::-1], reordered)):
        result = fingerprint_batches_from_host(
            batches_for(ordering, profile.identity, batch_size),
            context,
            start=start,
            threads=threads,
        )
        assert result.value.words.tolist() == expected
        whole = next(batches_for(ordering, profile.identity, len(ordering)))
        assert (
            fingerprint_batch(
                whole.words,
                whole.offsets,
                whole.lengths,
                context,
                start=start,
                partitions=2,
            ).words.tolist()
            == expected
        )
