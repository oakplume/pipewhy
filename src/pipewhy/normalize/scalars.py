"""Typed scalar payloads for normalization wire format 1."""

from array import array
from enum import Enum, IntEnum
from datetime import datetime, timezone
from decimal import Decimal
from typing import NamedTuple
import unicodedata
import struct
from zoneinfo import ZoneInfo

from pipewhy.normalize.profiles import Profile


class _Absence(Enum):
    MISSING = 0


MISSING = _Absence.MISSING


class TypeCode(IntEnum):
    MISSING = 0
    NULL = 1
    BOOL = 2
    INT64 = 3
    UINT64 = 4
    FLOAT64 = 5
    TEXT = 6
    BYTES = 7
    DECIMAL = 8
    TIMESTAMP = 9


class EncodedValue(NamedTuple):
    kind: TypeCode
    words: array[int]


def encode_value(
    value: object, *, profile: Profile | str = Profile.STRICT
) -> EncodedValue:
    profile = Profile(profile)
    if value is MISSING:
        return EncodedValue(TypeCode.MISSING, array("Q"))
    if value is None:
        return EncodedValue(TypeCode.NULL, array("Q"))
    if type(value) is bool:
        return EncodedValue(TypeCode.BOOL, array("Q", [int(value)]))
    if type(value) is int:
        if not -(2**63) <= value <= 2**64 - 1:
            raise OverflowError("Integer normalization requires int64/uint64 range")
        kind = TypeCode.INT64 if value < 0 else TypeCode.UINT64
        return EncodedValue(kind, array("Q", [value & (2**64 - 1)]))
    if type(value) is str:
        text = (
            unicodedata.normalize("NFC", value) if profile is Profile.LOGICAL else value
        )
        return EncodedValue(TypeCode.TEXT, _pack_bytes(text.encode("utf-8")))
    if type(value) is bytes:
        return EncodedValue(TypeCode.BYTES, _pack_bytes(value))
    if type(value) is datetime:
        return EncodedValue(TypeCode.TIMESTAMP, _encode_timestamp(value, profile))
    if type(value) is Decimal:
        return EncodedValue(TypeCode.DECIMAL, _encode_decimal(value, profile))
    if type(value) is float:
        word = struct.unpack("<Q", struct.pack("<d", value))[0]
        if profile is Profile.LOGICAL:
            magnitude = word & 0x7FFFFFFFFFFFFFFF
            if magnitude == 0:
                word = 0
            elif magnitude > 0x7FF0000000000000:
                word = 0x7FF8000000000000
        return EncodedValue(TypeCode.FLOAT64, array("Q", [word]))
    raise TypeError(f"Unsupported normalization type: {type(value).__name__}")


def _pack_bytes(value: bytes) -> array[int]:
    words = array("Q", [len(value)])
    words.extend(
        int.from_bytes(value[offset : offset + 8], "little")
        for offset in range(0, len(value), 8)
    )
    return words


def _encode_timestamp(value: datetime, profile: Profile) -> array[int]:
    zone = value.tzinfo
    if zone is not None and type(zone) not in (timezone, ZoneInfo):
        raise TypeError("Timestamp timezone must be fixed timezone or ZoneInfo")
    if type(zone) is ZoneInfo and zone.key is None:
        raise ValueError("ZoneInfo timestamp requires a stable zone key")
    if profile is Profile.LOGICAL:
        value = value.astimezone(timezone.utc) if zone is not None else value
        value = value.replace(fold=0)
        zone = value.tzinfo
    kind = 0
    offset_micros = 0
    name = ""
    if zone is not None:
        offset = value.utcoffset()
        if offset is None:
            raise ValueError("Aware timestamp must have a UTC offset")
        offset_micros = (
            offset.days * 86400 + offset.seconds
        ) * 1000000 + offset.microseconds
        kind = 2 if type(zone) is ZoneInfo else 1
        name = zone.key if type(zone) is ZoneInfo else value.tzname()
        if name is None:
            raise ValueError("Aware timestamp must have a stable zone name")
    words = array(
        "Q",
        [
            value.year,
            value.month,
            value.day,
            value.hour,
            value.minute,
            value.second,
            value.microsecond,
            value.fold,
            kind,
            offset_micros & (2**64 - 1),
        ],
    )
    words.extend(_pack_bytes(name.encode("utf-8")))
    return words


def _encode_decimal(value: Decimal, profile: Profile) -> array[int]:
    sign, digits, exponent = value.as_tuple()
    if profile is Profile.LOGICAL:
        if exponent in ("n", "N"):
            sign, digits, exponent = 0, (), "n"
        elif isinstance(exponent, int):
            if not any(digits):
                sign, digits, exponent = 0, (0,), 0
            else:
                end = len(digits)
                while digits[end - 1] == 0:
                    end -= 1
                exponent += len(digits) - end
                digits = digits[:end]
    if isinstance(exponent, int):
        kind, exponent_sign, magnitude = 0, int(exponent < 0), abs(exponent)
        if magnitude > 2**64 - 1:
            raise OverflowError("Decimal exponent exceeds uint64 magnitude")
    else:
        kind, exponent_sign, magnitude = {"F": 1, "n": 2, "N": 3}[exponent], 0, 0
    coefficient = 0
    for digit in digits:
        coefficient = coefficient * 10 + digit
    coefficient_words = array("Q", [coefficient & (2**64 - 1)])
    coefficient >>= 64
    while coefficient:
        coefficient_words.append(coefficient & (2**64 - 1))
        coefficient >>= 64
    words = array(
        "Q", [sign, kind, exponent_sign, magnitude, len(digits), len(coefficient_words)]
    )
    words.extend(coefficient_words)
    return words
