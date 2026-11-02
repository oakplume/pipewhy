from decimal import Decimal

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING


def test_empty_record_has_explicit_version_domain_and_count():
    record = encode_record([])
    assert record.words.tolist() == [1, 2, 0]
    assert record.profile_id == Profile.STRICT.identity


def test_record_golden_words_sort_fields_and_frame_each_payload():
    record = encode_record([(5, True), (1, None)])
    assert record.words.tolist() == [1, 2, 2, 1, 1, 0, 5, 2, 1, 1]
    assert record.words.typecode == "Q"


def test_field_input_order_is_not_identity():
    assert encode_record([(4, "x"), (1, 12)]) == encode_record([(1, 12), (4, "x")])


@pytest.mark.parametrize(
    "fields",
    [
        [(1, "ab"), (2, "c")],
        [(1, "a"), (2, "bc")],
        [(1, "x"), (2, "y")],
        [(1, "y"), (2, "x")],
        [(1, MISSING)],
        [(1, None)],
        [],
        [(2, None)],
    ],
)
def test_record_boundaries_and_associations_are_distinct(fields):
    cases = [
        [(1, "ab"), (2, "c")],
        [(1, "a"), (2, "bc")],
        [(1, "x"), (2, "y")],
        [(1, "y"), (2, "x")],
        [(1, MISSING)],
        [(1, None)],
        [],
        [(2, None)],
    ]
    words = encode_record(fields).words.tolist()
    assert sum(encode_record(case).words.tolist() == words for case in cases) == 1


@pytest.mark.parametrize("identifier", [-1, 2**64 - 1, 2**64, True, 1.0, "1"])
def test_invalid_field_ids_fail_before_sorting(identifier):
    with pytest.raises(ValueError, match="field IDs"):
        encode_record([(1, 0), (identifier, 0)])


def test_duplicate_field_ids_are_not_implicitly_overwritten():
    with pytest.raises(ValueError, match="Duplicate record field ID"):
        encode_record([(1, "first"), (1, "second")])


def test_unsupported_field_value_is_not_omitted():
    with pytest.raises(TypeError, match="Unsupported normalization type"):
        encode_record([(1, object())])


def test_profile_identity_travels_with_payload():
    strict = encode_record([(1, Decimal("1.00"))])
    logical = encode_record([(1, Decimal("1.00"))], profile=Profile.LOGICAL)
    assert strict.profile_id != logical.profile_id
    assert strict.words != logical.words
    assert encode_record([(1, Decimal("1.0"))], profile=Profile.LOGICAL) == logical


def test_one_shot_iterables_are_supported_without_shared_mutable_output():
    first = encode_record((item for item in [(1, 10)]))
    second = encode_record([(1, 10)])
    first.words[-1] = 20
    assert second.words[-1] == 10
