"""Bounded JSON object and scalar interpretation shared by JSON formats."""

from decimal import Decimal
from typing import NamedTuple, Protocol


class NumberToken(NamedTuple):
    token: str
    integer: bool


class JsonValueError(ValueError):
    def __init__(self, reason: str, field_id: int | None = None):
        self.reason = reason
        self.field_id = field_id
        super().__init__(reason)


class ScalarField(Protocol):
    @property
    def field_id(self) -> int: ...
    @property
    def kind(self) -> str: ...
    @property
    def nullable(self) -> bool: ...


class ScalarLimits(Protocol):
    @property
    def field_bytes(self) -> int: ...
    @property
    def number_bytes(self) -> int: ...
    @property
    def decimal_exponent(self) -> int: ...


def unique_pairs(pairs: list[tuple[str, object]], limit: int) -> dict[str, object]:
    if len(pairs) > limit:
        raise JsonValueError("FIELD_COUNT_LIMIT")
    result = {}
    for key, value in pairs:
        if key in result:
            raise JsonValueError("DUPLICATE_FIELD")
        result[key] = value
    return result


def scalar_value(field: ScalarField, value: object, limits: ScalarLimits) -> object:
    if value is None:
        if field.nullable:
            return None
        raise JsonValueError("NULL_NOT_ALLOWED", field.field_id)
    if field.kind == "text" and type(value) is str:
        if len(value.encode("utf-8")) > limits.field_bytes:
            raise JsonValueError("FIELD_LIMIT", field.field_id)
        return value
    if field.kind == "boolean" and type(value) is bool:
        return value
    if isinstance(value, NumberToken) and field.kind in ("int64", "uint64", "decimal"):
        token = value.token
        if len(token) > limits.number_bytes:
            raise JsonValueError("NUMBER_LIMIT", field.field_id)
        if field.kind != "decimal" and value.integer and len(token.lstrip("-")) <= 20:
            number = int(token)
            lower, upper = (
                (-(2**63), 2**63 - 1) if field.kind == "int64" else (0, 2**64 - 1)
            )
            if lower <= number <= upper:
                return number
        if field.kind == "decimal":
            exponent = token.lower().partition("e")[2]
            if exponent and (
                len(exponent.lstrip("+-")) > 9
                or abs(int(exponent)) > limits.decimal_exponent
            ):
                raise JsonValueError("NUMBER_LIMIT", field.field_id)
            decimal = Decimal(token)
            decimal_exponent = decimal.as_tuple().exponent
            if (
                type(decimal_exponent) is int
                and abs(decimal_exponent) <= limits.decimal_exponent
            ):
                return decimal
            raise JsonValueError("NUMBER_LIMIT", field.field_id)
    raise JsonValueError("INVALID_VALUE", field.field_id)
