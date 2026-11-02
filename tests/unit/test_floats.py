from decimal import Decimal
import struct

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize.scalars import TypeCode, encode_value


@pytest.mark.parametrize(
    "word",
    [
        0,
        0x8000000000000000,
        0x3FF0000000000000,
        0xBFF0000000000000,
        0x7FF0000000000000,
        0xFFF0000000000000,
        0x7FF8000000000001,
        0xFFF8000000000002,
        0x7FF0000000000001,
        1,
        0x7FEFFFFFFFFFFFFF,
    ],
)
def test_strict_float_preserves_ieee_word_exactly(word):
    value = struct.unpack("<d", struct.pack("<Q", word))[0]
    encoded = encode_value(value)
    assert encoded.kind is TypeCode.FLOAT64
    assert encoded.words.tolist() == [word]


@pytest.mark.parametrize(
    "word,expected",
    [
        (0, 0),
        (0x8000000000000000, 0),
        (0x7FF8000000000001, 0x7FF8000000000000),
        (0xFFF8000000000002, 0x7FF8000000000000),
        (0x7FF0000000000001, 0x7FF8000000000000),
        (0x7FF0000000000000, 0x7FF0000000000000),
        (0xFFF0000000000000, 0xFFF0000000000000),
        (1, 1),
        (0x3FF0000000000000, 0x3FF0000000000000),
    ],
)
def test_logical_float_changes_only_zero_and_nan(word, expected):
    value = struct.unpack("<d", struct.pack("<Q", word))[0]
    assert encode_value(value, profile=Profile.LOGICAL).words.tolist() == [expected]


def test_float_does_not_collapse_to_integer_bool_or_decimal():
    kinds = {
        encode_value(value, profile=Profile.LOGICAL).kind
        for value in (True, 1, 1.0, Decimal("1.0"))
    }
    assert len(kinds) == 4
