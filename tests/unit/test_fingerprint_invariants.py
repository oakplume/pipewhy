from decimal import Decimal
from hashlib import sha256
from itertools import batched, permutations
import random

import pytest

from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING

SCHEMA = sha256(
    b"fixture: field 0 row key uint64; field 1 tagged C2 scalar union"
).hexdigest()


@pytest.mark.parametrize("profile", list(Profile))
def test_every_unordered_permutation_preserves_duplicate_multiplicity(profile):
    context = FingerprintContext(SCHEMA, profile.identity)
    records = [
        encode_record([(0, key), (1, value)], profile=profile)
        for key, value in [(0, "é"), (1, Decimal("1.00")), (0, "é"), (2, None)]
    ]
    expected = fingerprint(records, context)
    for permutation in permutations(records):
        assert fingerprint(iter(permutation), context) == expected
    assert expected.count == 4


@pytest.mark.parametrize("profile", list(Profile))
def test_duplicate_add_remove_cycles_preserve_count_and_sum(profile):
    context = FingerprintContext(SCHEMA, profile.identity)
    record = encode_record([(0, 1), (1, MISSING)], profile=profile)
    one = fingerprint([record], context)
    many = fingerprint([record] * 65, context)
    assert many.count == 65
    assert many.total == one.total * 65 % (2**256)
    assert many != one
    for _ in range(65):
        many = many.remove(one)
    assert many == FingerprintState.empty(context)


@pytest.mark.parametrize("profile", list(Profile))
def test_cross_row_field_swaps_are_visible_even_when_column_multisets_match(profile):
    context = FingerprintContext(SCHEMA, profile.identity)
    baseline = [[(0, 0), (1, "first")], [(0, 1), (1, "second")]]
    swapped = [[(0, 0), (1, "second")], [(0, 1), (1, "first")]]
    assert sorted(
        value for row in baseline for field, value in row if field == 1
    ) == sorted(value for row in swapped for field, value in row if field == 1)
    encode = lambda rows: [encode_record(row, profile=profile) for row in rows]
    assert fingerprint(encode(baseline), context) != fingerprint(
        encode(swapped), context
    )


def balanced_merge(partitions):
    while len(partitions) > 1:
        partitions = [
            group[0] if len(group) == 1 else group[0].merge(group[1])
            for group in batched(partitions, 2)
        ]
    return partitions[0]


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("batch_size", [1, 2, 7, 32, 1000])
def test_partitions_and_merge_tree_match_whole_computation(profile, mode, batch_size):
    context = FingerprintContext(SCHEMA, profile.identity, mode)
    records = [
        encode_record([(0, index), (1, bytes(range(index % 20)))], profile=profile)
        for index in range(33)
    ]
    start = 42 if mode is Mode.ORDERED else 0
    expected = fingerprint(records, context, start=start)
    partitions = [
        fingerprint(group, context, start=start + offset if mode is Mode.ORDERED else 0)
        for offset, group in zip(
            range(0, len(records), batch_size),
            batched(records, batch_size),
            strict=True,
        )
    ]
    if mode is Mode.MULTISET:
        random.Random(917).shuffle(partitions)
    sequential = FingerprintState.empty(context, start=start)
    for partition in partitions:
        sequential = sequential.merge(partition)
    assert sequential == expected
    assert balanced_merge(partitions) == expected


@pytest.mark.parametrize("profile", list(Profile))
def test_ordered_sequences_distinguish_swaps_without_changing_multiset_result(profile):
    ordered = FingerprintContext(SCHEMA, profile.identity, Mode.ORDERED)
    multiset = FingerprintContext(SCHEMA, profile.identity, Mode.MULTISET)
    records = [
        encode_record([(0, index), (1, "same payload")], profile=profile)
        for index in range(4)
    ]
    reversed_records = list(reversed(records))
    assert fingerprint(records, ordered) != fingerprint(reversed_records, ordered)
    assert fingerprint(records, multiset) == fingerprint(reversed_records, multiset)
    duplicate = encode_record([(0, 0)], profile=profile)
    assert fingerprint([duplicate, duplicate], ordered) == fingerprint(
        iter([duplicate, duplicate]), ordered
    )
