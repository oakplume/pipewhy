from array import array
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import blake2b, sha256
import json
from pathlib import Path
import random

import pytest

from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import EncodedRecord, encode_record
from pipewhy.normalize.scalars import MISSING

SCHEMA = sha256(b"tagged C2 scalar union plus uint64 row key").hexdigest()
DESCRIPTOR = (
    b"pipewhy.fingerprint\0blake2b-sum256-v1\0wire=1\0record=c2-v1"
    b"\0digest=32\0sum=mod2^256\0count=uint64\0ordered=global-position"
)


def independent_total(records, context, start):
    header = (
        DESCRIPTOR
        + bytes(1)
        + bytes.fromhex(context.profile_id)
        + bytes.fromhex(context.schema_id)
        + bytes([context.mode == Mode.ORDERED])
    )
    contributions = []
    for index, record in enumerate(records):
        prefix = (
            (start + index).to_bytes(8, "little")
            if context.mode == Mode.ORDERED
            else b""
        )
        message = (
            header
            + prefix
            + b"".join(word.to_bytes(8, "little") for word in record.words)
        )
        digest = blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest()
        contributions.append(int.from_bytes(digest, "little"))
    return sum(contributions) % (2**256)


@pytest.mark.parametrize("seed", [0, 1, 7, 19, 41, 97, 173, 271])
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_seeded_updates_match_independent_full_buffer_oracle(seed, profile, mode):
    generator = random.Random(seed)
    values = [
        MISSING,
        None,
        False,
        -(2**63),
        2**64 - 1,
        -0.0,
        float("nan"),
        "e\u0301",
        bytes(range(9)),
        Decimal("12345678901234567890.00"),
        datetime(2026, 10, 30, tzinfo=timezone.utc),
    ]
    pool = [
        encode_record([(0, index % 3), (1, value)], profile=profile)
        for index, value in enumerate(values)
    ]
    context = FingerprintContext(SCHEMA, profile.identity, mode)
    start = 17 if mode is Mode.ORDERED else 0
    live = []
    state = FingerprintState.empty(context, start=start)
    for step in range(60):
        if not live or generator.random() < 0.65:
            record = generator.choice(pool)
            live.append(record)
            state = state.add(record)
        else:
            index = (
                len(live) - 1
                if mode is Mode.ORDERED
                else generator.randrange(len(live))
            )
            record = live.pop(index)
            removed = fingerprint(
                [record], context, start=start + index if mode is Mode.ORDERED else 0
            )
            state = state.remove(removed)
        assert state.count == len(live)
        assert state.total == independent_total(live, context, start)
        assert state == fingerprint(iter(live), context, start=start)
        if step % 10 == 0:
            state = FingerprintState.from_words(context, state.words)


def test_fingerprint_consumer_accepts_c2_portable_golden_records():
    fixture = json.loads(
        (Path(__file__).parents[1] / "fixtures" / "normalization_v1.json").read_text(
            encoding="utf-8"
        )
    )
    for case in fixture["records"]:
        profile = Profile(case["profile"])
        context = FingerprintContext(SCHEMA, profile.identity)
        record = EncodedRecord(profile.identity, array("Q", map(int, case["words"])))
        result = fingerprint([record], context)
        assert result.count == 1
        assert result.total == independent_total([record], context, 0)
