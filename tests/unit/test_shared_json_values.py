from decimal import Decimal
import json

import pytest

from pipewhy.formats import JsonlField, JsonlLimits
from pipewhy.formats._json_values import (
    JsonValueError,
    NumberToken,
    scalar_value,
    unique_pairs,
)

LIMITS = JsonlLimits(4096, 1024, 256, 8, 2, 1024, 100, 32, 100)


def test_number_token_retains_json_numeric_representation():
    parsed = json.loads(
        '{"a":1.20,"b":1,"c":-0.00}',
        parse_int=lambda text: NumberToken(text, True),
        parse_float=lambda text: NumberToken(text, False),
        object_pairs_hook=lambda pairs: unique_pairs(pairs, 8),
    )
    decimal = JsonlField(7, "amount", "decimal")
    first, negative_zero = scalar_value(decimal, parsed["a"], LIMITS), scalar_value(
        decimal, parsed["c"], LIMITS
    )
    assert isinstance(first, Decimal) and isinstance(negative_zero, Decimal)
    assert first.as_tuple() == Decimal("1.20").as_tuple()
    assert negative_zero.as_tuple() == Decimal("-0.00").as_tuple()
    assert scalar_value(JsonlField(9, "n", "int64"), parsed["b"], LIMITS) == 1


@pytest.mark.parametrize(
    "source,limit,reason",
    [
        ('{"x":1,"x":2}', 2, "DUPLICATE_FIELD"),
        ('{"x":1,"y":2}', 1, "FIELD_COUNT_LIMIT"),
    ],
)
def test_object_decoder_rejects_ambiguous_or_excess_fields(source, limit, reason):
    with pytest.raises(JsonValueError) as error:
        json.loads(source, object_pairs_hook=lambda pairs: unique_pairs(pairs, limit))
    assert error.value.reason == reason


def test_scalar_errors_identify_field_without_exposing_value():
    field = JsonlField(42, "amount", "int64")
    with pytest.raises(JsonValueError) as error:
        scalar_value(field, "private-value", LIMITS)
    assert error.value.reason == "INVALID_VALUE"
    assert error.value.field_id == 42
    assert "private-value" not in str(error.value)
