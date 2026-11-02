from hashlib import sha256

import pytest

from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

SCHEMA = sha256(b"field 0 uint64").hexdigest()


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_known_member_removal_matches_recomputation(profile, mode):
    context = FingerprintContext(SCHEMA, profile.identity, mode)
    records = [encode_record([(0, value)], profile=profile) for value in [3, 7, 3, 11]]
    start = 7 if mode is Mode.ORDERED else 0
    whole = fingerprint(records, context, start=start)
    suffix_start = start + 2 if mode is Mode.ORDERED else 0
    suffix = fingerprint(records[2:], context, start=suffix_start)
    expected = fingerprint(records[:2], context, start=start)
    assert whole.remove(suffix) == expected
    assert whole.count == 4
    assert whole.remove(whole) == FingerprintState.empty(context, start=start)
    empty_start = start + 4 if mode is Mode.ORDERED else 0
    assert whole.remove(FingerprintState.empty(context, start=empty_start)) == whole


def test_multiset_can_remove_noncontiguous_duplicates():
    context = FingerprintContext(SCHEMA)
    repeated, other = encode_record([(0, 42)]), encode_record([(0, 7)])
    whole = fingerprint([repeated, other, repeated], context)
    assert whole.remove(fingerprint([repeated, repeated], context)) == fingerprint(
        [other], context
    )


def test_subtraction_wraps_uint256_and_borrows_across_limbs():
    context = FingerprintContext(SCHEMA)
    left = FingerprintState(context, NULL_ID, 2, 0)
    removed = FingerprintState(context, NULL_ID, 1, 1)
    assert left.remove(removed).words.tolist() == [
        1,
        0,
        NULL_ID,
        1,
        NULL_ID,
        NULL_ID,
        NULL_ID,
        NULL_ID,
    ]
    left = FingerprintState(context, NULL_ID, 2, 1 << 192)
    assert left.remove(removed).words.tolist() == [
        1,
        0,
        NULL_ID,
        1,
        NULL_ID,
        NULL_ID,
        NULL_ID,
        0,
    ]


def test_removal_rejects_underflow_and_incompatible_metadata():
    context = FingerprintContext(SCHEMA)
    single = fingerprint([encode_record([])], context)
    with pytest.raises(ValueError, match="underflow"):
        single.remove(single.merge(single))
    other_context = FingerprintContext("0" * 64)
    with pytest.raises(ValueError, match="contexts are incompatible"):
        single.remove(FingerprintState.empty(other_context))


@pytest.mark.parametrize("start,count", [(7, 1), (8, 1), (0, 1), (6, 4), (11, 0)])
def test_ordered_removal_rejects_prefix_interior_rebased_or_nonadjacent_ranges(
    start, count
):
    context = FingerprintContext(SCHEMA, mode=Mode.ORDERED)
    whole = FingerprintState(context, 7, 3, 100)
    with pytest.raises(ValueError, match="underflow|original contiguous suffix"):
        whole.remove(FingerprintState(context, start, count, 0))


def test_zero_residual_count_cannot_hide_nonzero_residual_sum():
    context = FingerprintContext(SCHEMA)
    whole = fingerprint([encode_record([(0, 42)])], context)
    not_a_member = fingerprint([encode_record([(0, 43)])], context)
    with pytest.raises(ValueError, match="zero sum"):
        whole.remove(not_a_member)
