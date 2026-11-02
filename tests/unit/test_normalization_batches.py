from decimal import Decimal
from itertools import batched
import random

import pytest

from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("batch_size", [1, 2, 3, 8, 17, 1000])
def test_partitions_preserve_record_identity_order_and_multiplicity(
    profile, batch_size
):
    records = [
        [(0, MISSING), (1, None)],
        [(1, "e\u0301"), (0, Decimal("1.00"))],
        [],
        [(0, bytes(range(17))), (3, -0.0)],
    ]
    records += records[:2]
    random.Random(713).shuffle(records)
    expected = [encode_record(record, profile=profile) for record in records]
    actual = [
        encode_record(iter(reversed(record)), profile=profile)
        for batch in batched(iter(records), batch_size)
        for record in batch
    ]
    assert actual == expected
    assert len(actual) == 6
    assert len({(record.profile_id, record.words.tobytes()) for record in actual}) == 4


@pytest.mark.parametrize("profile", list(Profile))
def test_returned_record_storage_is_independent(profile):
    first = encode_record([(0, 42)], profile=profile)
    retained = first.words.tolist()
    later = encode_record([(0, 42)], profile=profile)
    later.words[0] = 999
    assert first.words.tolist() == retained
    assert encode_record([(0, 42)], profile=profile).words.tolist() == retained
