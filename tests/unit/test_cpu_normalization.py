from array import array
from hashlib import blake2b, sha256
import json
from pathlib import Path
import random

import pytest

from pipewhy.fingerprint.cpu import (
    RecordBatch,
    fingerprint_batch,
    fingerprint_batches,
    record_contributions,
)
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

GOLDEN = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "normalization_v1.json").read_text(
        encoding="utf-8"
    )
)
SCHEMA = sha256(
    b"field 17: C2 tagged scalar union; all fixture types selected"
).hexdigest()


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize(
    "case", GOLDEN["scalars"] + GOLDEN["records"], ids=lambda case: case["name"]
)
def test_native_normalization_golden_words_match_independent_hashlib_framing(
    case, mode
):
    payload = list(map(int, case["words"]))
    words = array(
        "Q",
        (
            [1, 2, 1, 17, case["kind"], len(payload), *payload]
            if "kind" in case
            else payload
        ),
    )
    context = FingerprintContext(SCHEMA, Profile(case["profile"]).identity, mode)
    start = NULL_ID - 1 if mode is Mode.ORDERED else 0
    position = start.to_bytes(8, "little") if mode is Mode.ORDERED else b""
    framed = (
        context.header
        + position
        + b"".join(word.to_bytes(8, "little") for word in words)
    )
    expected = int.from_bytes(
        blake2b(framed, digest_size=32, person=b"PipeWhyRecordV1").digest(), "little"
    )
    offsets, lengths = array("Q", [0]), array("Q", [len(words)])
    limbs = record_contributions(words, offsets, lengths, context, start=start)
    assert (
        sum(int(limb) << (64 * index) for index, limb in enumerate(limbs)) == expected
    )
    result = fingerprint_batch(words, offsets, lengths, context, start=start)
    assert result.count == 1 and result.total == expected
    assert result.start == (start if mode is Mode.ORDERED else NULL_ID)


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("seed", range(4))
def test_physical_pool_order_padding_and_stream_boundaries_do_not_change_logical_records(
    mode, seed
):
    generator = random.Random(seed)
    context = FingerprintContext(
        sha256(b"field 0 uint64; field 1 binary").hexdigest(), mode=mode
    )
    records = [
        encode_record(
            [(0, index % 5), (1, bytes([index]) * generator.randrange(0, 27))]
        )
        for index in range(19)
    ]
    order = list(range(len(records)))
    generator.shuffle(order)
    pool = array("Q", [NULL_ID])
    offsets, lengths = array("Q", [0]) * len(records), array("Q", [0]) * len(records)
    for index in order:
        offsets[index], lengths[index] = len(pool), len(records[index].words)
        pool.extend(records[index].words)
        pool.extend([NULL_ID] * generator.randrange(1, 4))
    start = NULL_ID - len(records) if mode is Mode.ORDERED else 0
    expected = fingerprint(records, context, start=start)
    assert (
        fingerprint_batch(pool, offsets, lengths, context, start=start, partitions=1)
        == expected
    )
    assert (
        fingerprint_batch(pool, offsets, lengths, context, start=start, partitions=3)
        == expected
    )

    def batches():
        left = 0
        while left < len(records):
            right = min(len(records), left + generator.randrange(1, 7))
            yield RecordBatch(
                context.profile_id, pool, offsets[left:right], lengths[left:right]
            )
            left = right

    assert (
        fingerprint_batches(batches(), context, start=start, partitions=2) == expected
    )
