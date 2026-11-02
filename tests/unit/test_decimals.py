from decimal import Decimal, Inexact, Rounded, localcontext

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize.scalars import TypeCode, encode_value


@pytest.mark.parametrize(
    "text,words",
    [
        ("1.00", [0, 0, 1, 2, 3, 1, 100]),
        ("-0.00", [1, 0, 1, 2, 1, 1, 0]),
        ("1E+3", [0, 0, 0, 3, 1, 1, 1]),
        ("Infinity", [0, 1, 0, 0, 1, 1, 0]),
        ("-Infinity", [1, 1, 0, 0, 1, 1, 0]),
        ("NaN", [0, 2, 0, 0, 0, 1, 0]),
        ("-NaN123", [1, 2, 0, 0, 3, 1, 123]),
        ("sNaN", [0, 3, 0, 0, 0, 1, 0]),
        ("18446744073709551617", [0, 0, 0, 0, 20, 2, 1, 1]),
    ],
)
def test_decimal_golden_words_preserve_representation(text, words):
    encoded = encode_value(Decimal(text))
    assert encoded.kind is TypeCode.DECIMAL
    assert encoded.words.tolist() == words


@pytest.mark.parametrize(
    "left,right",
    [
        ("1.00", "1.0"),
        ("-0.00", "0"),
        ("0.0100", "0.01"),
        ("1000", "1E+3"),
        ("-NaN123", "sNaN42"),
    ],
)
def test_logical_decimal_equivalences_are_opt_in(left, right):
    assert encode_value(Decimal(left)) != encode_value(Decimal(right))
    assert encode_value(Decimal(left), profile=Profile.LOGICAL) == encode_value(
        Decimal(right), profile=Profile.LOGICAL
    )


def test_logical_decimal_keeps_signed_infinity_and_numeric_sign():
    assert encode_value(Decimal("-Infinity"), profile=Profile.LOGICAL) != encode_value(
        Decimal("Infinity"), profile=Profile.LOGICAL
    )
    assert encode_value(Decimal("-1.0"), profile=Profile.LOGICAL) != encode_value(
        Decimal("1.0"), profile=Profile.LOGICAL
    )


@pytest.mark.parametrize("profile", list(Profile))
def test_decimal_context_precision_and_traps_cannot_round_encoding(profile):
    value = Decimal("1234567890.000000123400")
    baseline = encode_value(value, profile=profile)
    with localcontext() as context:
        context.prec = 1
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        assert encode_value(value, profile=profile) == baseline


def test_long_coefficient_does_not_depend_on_integer_string_conversion_limit():
    value = Decimal((0, (1,) * 4500, -2))
    encoded = encode_value(value)
    assert encoded.words[4] == 4500
    assert encoded.words[5] > 1
