"""Exact selected-value checks for the C2 cents_to_dollars_v1 invariant."""

from enum import StrEnum
from typing import NamedTuple

from pipewhy.lineage.checks import CheckStatus
from pipewhy.normalize.batches import uint64_words
from pipewhy.normalize.scalars import EncodedValue, TypeCode


class NumericReason(StrEnum):
    MATCH = "MATCH"
    DIFFERENT = "DIFFERENT"
    AMOUNT_UNAVAILABLE = "AMOUNT_UNAVAILABLE"
    NONFINITE = "NONFINITE"
    UNSUPPORTED_TYPE = "UNSUPPORTED_TYPE"


class NumericCheck(NamedTuple):
    status: CheckStatus
    reason: NumericReason


def _kind(value):
    if type(value.kind) not in (int, TypeCode):
        raise ValueError("Numeric checks require recognized C2 type codes")
    return TypeCode(value.kind)


def _integer(kind, words):
    if len(words) != 1:
        raise ValueError("C2 integers require exactly one payload word")
    word = words[0]
    if kind is TypeCode.INT64:
        if word < 2**63:
            raise ValueError("C2 negative int64 payload has no sign bit")
        return word - 2**64
    return word


def _decimal_parts(words):
    if (
        len(words) < 7
        or words[0] not in (0, 1)
        or words[1] not in (0, 1, 2, 3)
        or words[2] not in (0, 1)
    ):
        raise ValueError("Malformed C2 Decimal header")
    sign, kind, exponent_sign, magnitude, digits, count = words[:6]
    if count < 1 or len(words) != 6 + count or (count > 1 and words[-1] == 0):
        raise ValueError("Malformed C2 Decimal coefficient bounds")
    if (magnitude == 0 and exponent_sign != 0) or (kind != 0 and magnitude != 0):
        raise ValueError("Malformed C2 Decimal exponent flags")
    if kind != 0:
        return None
    coefficient = sum(word << (64 * index) for index, word in enumerate(words[6:]))
    if coefficient == 0:
        if digits != 1:
            raise ValueError("C2 finite zero requires one coefficient digit")
    else:
        # The bit-length bound prevents an untrusted digit count from allocating a huge power.
        if (
            not 1 <= digits <= coefficient.bit_length()
            or not 10 ** (digits - 1) <= coefficient < 10**digits
        ):
            raise ValueError("C2 Decimal digit count differs from coefficient")
    exponent = -magnitude if exponent_sign else magnitude
    return sign, coefficient, exponent


def _matches(cents, parts):
    sign, coefficient, exponent = parts
    if coefficient == 0:
        return cents == 0
    if cents == 0 or (cents < 0) != bool(sign):
        return False
    magnitude = abs(cents)
    shift = exponent + 2
    if shift >= 0:
        if shift >= magnitude.bit_length():
            return False
        return coefficient * 10**shift == magnitude
    shift = -shift
    if shift >= coefficient.bit_length():
        return False
    return coefficient == magnitude * 10**shift


def check_cents_to_dollars(
    source: EncodedValue,
    target: EncodedValue,
    *,
    word_limit: int = 256,
) -> NumericCheck:
    """Compare current C2 numeric payloads without float conversion or Decimal rounding."""
    if type(source) is not EncodedValue or type(target) is not EncodedValue:
        raise TypeError("Numeric checks require selected C2 EncodedValue inputs")
    if type(word_limit) is not int or word_limit < 1:
        raise ValueError("Numeric word_limit must be a positive integer")
    source_kind, target_kind = _kind(source), _kind(target)
    source_words, target_words = uint64_words(source.words), uint64_words(target.words)
    if len(source_words) > word_limit or len(target_words) > word_limit:
        raise ValueError("Numeric payload exceeds configured word_limit")
    absent = (TypeCode.MISSING, TypeCode.NULL)
    for kind, words in ((source_kind, source_words), (target_kind, target_words)):
        if kind in absent and len(words) != 0:
            raise ValueError("C2 absent amounts cannot carry payload words")
    integer_kinds = (TypeCode.INT64, TypeCode.UINT64)
    cents = (
        _integer(source_kind, source_words) if source_kind in integer_kinds else None
    )
    parts = _decimal_parts(target_words) if target_kind is TypeCode.DECIMAL else None
    if source_kind not in (*integer_kinds, *absent) or target_kind not in (
        TypeCode.DECIMAL,
        *absent,
    ):
        return NumericCheck(CheckStatus.INCOMPARABLE, NumericReason.UNSUPPORTED_TYPE)
    if source_kind in absent or target_kind in absent:
        return NumericCheck(CheckStatus.UNKNOWN, NumericReason.AMOUNT_UNAVAILABLE)
    if parts is None:
        return NumericCheck(CheckStatus.UNKNOWN, NumericReason.NONFINITE)
    return (
        NumericCheck(CheckStatus.PASS, NumericReason.MATCH)
        if _matches(cents, parts)
        else NumericCheck(CheckStatus.FAIL, NumericReason.DIFFERENT)
    )
