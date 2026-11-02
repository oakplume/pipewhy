from array import array
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import encode_value


class CoercionTrap:
    def __str__(self):
        raise AssertionError("Implicit text conversion")

    def __int__(self):
        raise AssertionError("Implicit integer conversion")

    def __float__(self):
        raise AssertionError("Implicit float conversion")

    def __bytes__(self):
        raise AssertionError("Implicit bytes conversion")


class SourceText(str):
    pass


class SourceFloat(float):
    pass


class SourceDecimal(Decimal):
    pass


class SourceTimestamp(datetime):
    pass


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize(
    "value",
    [
        [],
        {},
        (),
        set(),
        frozenset(),
        array("Q", [1]),
        memoryview(b"value"),
        bytearray(b"value"),
        date(2026, 10, 30),
        timedelta(seconds=1),
        complex(1, 2),
        CoercionTrap(),
        SourceText("value"),
        SourceFloat(1.5),
        SourceDecimal("1.00"),
        SourceTimestamp(2026, 10, 30),
    ],
    ids=lambda value: type(value).__name__,
)
def test_unsupported_types_fail_without_coercion(value, profile):
    message = f"Unsupported normalization type: {type(value).__name__}"
    with pytest.raises(TypeError, match=f"^{message}$"):
        encode_value(value, profile=profile)
    with pytest.raises(TypeError, match=f"^{message}$"):
        encode_record([(0, 1), (1, value), (2, 3)], profile=profile)


@pytest.mark.parametrize("profile", list(Profile))
def test_failed_record_cannot_contaminate_subsequent_encoding(profile):
    expected = encode_record([(0, 1), (2, 3)], profile=profile)
    with pytest.raises(TypeError, match="CoercionTrap"):
        encode_record([(0, 1), (1, CoercionTrap()), (2, 3)], profile=profile)
    assert encode_record([(0, 1), (2, 3)], profile=profile) == expected


@pytest.mark.parametrize("value", [-(2**63) - 1, 2**64])
def test_overflow_is_not_reported_as_missing_or_wrapped(value):
    with pytest.raises(OverflowError, match="int64/uint64"):
        encode_record([(0, value)])
