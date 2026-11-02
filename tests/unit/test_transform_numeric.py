from array import array
from decimal import Decimal, Inexact, Rounded, localcontext
import random

import pytest

from pipewhy.lineage import CheckStatus, NumericReason, check_cents_to_dollars
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.scalars import EncodedValue, MISSING, TypeCode, encode_value


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize(
    "cents,dollars,status",
    [
        (100, "1.00", CheckStatus.PASS),
        (250, "2.50", CheckStatus.PASS),
        (251, "2.50", CheckStatus.FAIL),
        (0, "0", CheckStatus.PASS),
        (0, "-0.0000", CheckStatus.PASS),
        (1, "0.01", CheckStatus.PASS),
        (-1, "-0.01", CheckStatus.PASS),
        (-250, "-2.50", CheckStatus.PASS),
        (250, "-2.50", CheckStatus.FAIL),
        (-250, "2.50", CheckStatus.FAIL),
        (1, "0.0100", CheckStatus.PASS),
        (100000, "1E+3", CheckStatus.PASS),
        (1, "1E-1000000", CheckStatus.FAIL),
        (1, "1E+1000000", CheckStatus.FAIL),
        (0, "1E-1000000", CheckStatus.FAIL),
        (1, "0", CheckStatus.FAIL),
        (-(2**63), "-92233720368547758.08", CheckStatus.PASS),
        (NULL_ID, "184467440737095516.15", CheckStatus.PASS),
        (NULL_ID, "184467440737095516.16", CheckStatus.FAIL),
        (123456789, "1234567.89", CheckStatus.PASS),
        (10, ".1000000000000000000000000", CheckStatus.PASS),
        (25, "0.25", CheckStatus.PASS),
        (100, "1", CheckStatus.PASS),
        (10, "1", CheckStatus.FAIL),
        (1, "0.001", CheckStatus.FAIL),
        (0, "0E-9999999", CheckStatus.PASS),
        (0, "-0E+9999999", CheckStatus.PASS),
    ],
)
def test_exact_cents_rule_against_hand_authored_numeric_boundaries(
    cents, dollars, status, profile
):
    source, target = encode_value(cents, profile=profile), encode_value(
        Decimal(dollars), profile=profile
    )
    before = source.words.tobytes(), target.words.tobytes()
    result = check_cents_to_dollars(source, target)
    assert result.status is status
    assert result.reason is (
        NumericReason.MATCH if status is CheckStatus.PASS else NumericReason.DIFFERENT
    )
    assert (source.words.tobytes(), target.words.tobytes()) == before


def test_seeded_exact_decimal_tuple_oracle_is_independent_of_ambient_rounding():
    generator = random.Random(100)
    with localcontext() as context:
        context.prec = 1
        context.traps[Inexact] = context.traps[Rounded] = True
        for _ in range(64):
            cents = generator.randrange(-(2**63), 2**64)
            sign = int(cents < 0)
            digits = tuple(map(int, str(abs(cents))))
            exact = Decimal((sign, digits, -2))
            assert (
                check_cents_to_dollars(encode_value(cents), encode_value(exact)).status
                is CheckStatus.PASS
            )
            other = cents + 1
            changed = Decimal((int(other < 0), tuple(map(int, str(abs(other)))), -2))
            assert (
                check_cents_to_dollars(
                    encode_value(cents), encode_value(changed)
                ).status
                is CheckStatus.FAIL
            )
        assert not context.flags[Inexact] and not context.flags[Rounded]


@pytest.mark.parametrize(
    "special", ["Infinity", "-Infinity", "NaN", "NaN42", "-sNaN12"]
)
def test_nonfinite_decimal_is_unknown_not_a_rounding_error(special):
    result = check_cents_to_dollars(encode_value(1), encode_value(Decimal(special)))
    assert (
        result.status is CheckStatus.UNKNOWN
        and result.reason is NumericReason.NONFINITE
    )


@pytest.mark.parametrize(
    "source,target",
    [(MISSING, Decimal("1.00")), (None, Decimal("1.00")), (100, MISSING), (100, None)],
)
def test_missing_or_null_selected_amounts_remain_unknown(source, target):
    result = check_cents_to_dollars(encode_value(source), encode_value(target))
    assert (
        result.status is CheckStatus.UNKNOWN
        and result.reason is NumericReason.AMOUNT_UNAVAILABLE
    )


@pytest.mark.parametrize(
    "source,target",
    [
        (True, Decimal("0.01")),
        (1.0, Decimal("0.01")),
        (Decimal("100"), Decimal("1")),
        (100, 1),
        (100, "1.00"),
        (MISSING, False),
    ],
)
def test_valid_unsupported_types_are_incomparable_without_implicit_coercion(
    source, target
):
    result = check_cents_to_dollars(encode_value(source), encode_value(target))
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is NumericReason.UNSUPPORTED_TYPE
    )


@pytest.mark.parametrize(
    "sign,exponent_sign,coefficient,cents,status",
    [
        (0, 0, 1, 1, CheckStatus.FAIL),
        (0, 1, 1, 1, CheckStatus.FAIL),
        (1, 0, 0, 0, CheckStatus.PASS),
        (1, 1, 0, 0, CheckStatus.PASS),
    ],
)
def test_full_uint64_exponent_magnitude_is_handled_without_unbounded_powers(
    sign, exponent_sign, coefficient, cents, status
):
    target = EncodedValue(
        TypeCode.DECIMAL,
        array("Q", [sign, 0, exponent_sign, NULL_ID, 1, 1, coefficient]),
    )
    assert check_cents_to_dollars(encode_value(cents), target).status is status


@pytest.mark.parametrize(
    "words",
    [
        [],
        [0, 0, 0, 0, 1, 1],
        [2, 0, 0, 0, 1, 1, 0],
        [0, 4, 0, 0, 1, 1, 0],
        [0, 0, 2, 0, 1, 1, 0],
        [0, 0, 0, 0, 1, 0, 0],
        [0, 0, 0, 0, 1, 2, 1],
        [0, 0, 0, 0, 1, 2, 1, 0],
        [0, 0, 1, 0, 1, 1, 1],
        [0, 2, 0, 1, 0, 1, 0],
        [0, 0, 0, 0, 0, 1, 0],
        [0, 0, 0, 0, 2, 1, 0],
        [0, 0, 0, 0, 0, 1, 1],
        [0, 0, 0, 0, NULL_ID, 1, 1],
        [0, 0, 0, 0, 1, 1, 10],
    ],
)
def test_malformed_supported_decimal_payloads_raise_explicit_errors(words):
    with pytest.raises(ValueError):
        check_cents_to_dollars(
            encode_value(1), EncodedValue(TypeCode.DECIMAL, array("Q", words))
        )


@pytest.mark.parametrize(
    "kind,words",
    [
        (TypeCode.UINT64, []),
        (TypeCode.UINT64, [1, 2]),
        (TypeCode.INT64, [1]),
        (TypeCode.MISSING, [1]),
    ],
)
def test_bad_integer_and_absence_payloads_fail(kind, words):
    with pytest.raises(ValueError):
        check_cents_to_dollars(
            EncodedValue(kind, array("Q", words)), encode_value(Decimal("1"))
        )


def test_absent_target_cannot_carry_a_payload():
    with pytest.raises(ValueError, match="absent amounts"):
        check_cents_to_dollars(
            encode_value(1), EncodedValue(TypeCode.NULL, array("Q", [1]))
        )


@pytest.mark.parametrize("invalid", [None, {}, "amount"])
def test_selected_inputs_must_be_c2_values(invalid):
    with pytest.raises(TypeError, match="EncodedValue"):
        check_cents_to_dollars(invalid, encode_value(Decimal("1")))
    with pytest.raises(TypeError, match="EncodedValue"):
        check_cents_to_dollars(encode_value(100), invalid)


@pytest.mark.parametrize("invalid", [True, 99, "int"])
def test_invalid_c2_type_codes_are_not_silently_reinterpreted(invalid):
    with pytest.raises(ValueError):
        check_cents_to_dollars(
            EncodedValue(invalid, array("Q", [1])), encode_value(Decimal("1"))
        )


@pytest.mark.parametrize("invalid", [0, -1, True, 1.5])
def test_bad_numeric_limits_fail(invalid):
    with pytest.raises(ValueError, match="positive integer"):
        check_cents_to_dollars(
            encode_value(1), encode_value(Decimal(".01")), word_limit=invalid
        )


def test_numeric_payloads_require_uint64_and_obey_word_limits():
    with pytest.raises(TypeError, match="uint64"):
        check_cents_to_dollars(
            EncodedValue(TypeCode.INT64, array("q", [-1])),
            encode_value(Decimal("-.01")),
        )
    with pytest.raises(ValueError, match="exceeds configured word_limit"):
        check_cents_to_dollars(
            encode_value(1), encode_value(Decimal(".01")), word_limit=6
        )
    with pytest.raises(ValueError, match="exceeds configured word_limit"):
        check_cents_to_dollars(
            EncodedValue(TypeCode.UINT64, array("Q", [1] * 8)),
            encode_value(Decimal(".01")),
            word_limit=7,
        )
