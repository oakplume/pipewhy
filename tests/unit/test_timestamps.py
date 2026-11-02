from datetime import datetime, timedelta, timezone, tzinfo
import io
import struct
from zoneinfo import ZoneInfo

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize.scalars import TypeCode, encode_value


def test_naive_timestamp_golden_calendar_fields():
    encoded = encode_value(datetime(2026, 10, 30, 12, 34, 56, 123456, fold=1))
    assert encoded.kind is TypeCode.TIMESTAMP
    assert encoded.words.tolist() == [2026, 10, 30, 12, 34, 56, 123456, 1, 0, 0, 0]


def test_strict_offset_microseconds_and_zone_name_are_preserved():
    value = datetime(2026, 1, 1, tzinfo=timezone(timedelta(microseconds=-1), "custom"))
    words = encode_value(value).words.tolist()
    assert words[8:11] == [1, 18446744073709551615, 6]
    assert words[11] == 0x6D6F74737563


def test_logical_aware_timestamps_compare_same_instant():
    offset = datetime(2026, 1, 1, 12, tzinfo=timezone(timedelta(hours=1)))
    utc = datetime(2026, 1, 1, 11, tzinfo=timezone.utc)
    assert encode_value(offset) != encode_value(utc)
    assert encode_value(offset, profile=Profile.LOGICAL) == encode_value(
        utc, profile=Profile.LOGICAL
    )
    assert encode_value(
        utc.replace(tzinfo=None), profile=Profile.LOGICAL
    ) != encode_value(utc, profile=Profile.LOGICAL)


def test_logical_clears_fold_without_attaching_timezone_to_naive_values():
    value = datetime(2026, 1, 1, fold=1)
    assert encode_value(value) != encode_value(value.replace(fold=0))
    assert encode_value(value, profile=Profile.LOGICAL) == encode_value(
        value.replace(fold=0), profile=Profile.LOGICAL
    )
    assert encode_value(value, profile=Profile.LOGICAL).words[8] == 0


def fixed_zone(key):
    # Minimal UTC TZif v1 fixture (RFC 8536), independent of OS timezone databases.
    data = b"TZif" + bytes(16) + struct.pack(">6l", 0, 0, 0, 0, 1, 4)
    data += struct.pack(">lbb", 0, 0, 0) + b"UTC\x00"
    return ZoneInfo.from_file(io.BytesIO(data), key=key)


def test_zoneinfo_key_is_preserved_strictly_and_collapses_logically():
    region = datetime(2026, 1, 1, tzinfo=fixed_zone("Test/UTC"))
    utc = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert encode_value(region).words[8] == 2
    assert encode_value(region) != encode_value(utc)
    assert encode_value(region, profile=Profile.LOGICAL) == encode_value(
        utc, profile=Profile.LOGICAL
    )


def test_anonymous_zoneinfo_cannot_lose_source_identity():
    with pytest.raises(ValueError, match="stable zone key"):
        encode_value(datetime(2026, 1, 1, tzinfo=fixed_zone(None)))


def test_custom_timezone_is_not_evaluated_or_silently_accepted():
    class CustomZone(tzinfo):
        def tzname(self, value):
            raise AssertionError("Untrusted timezone must not be evaluated")

        def dst(self, value):
            raise AssertionError("Untrusted timezone must not be evaluated")

        def utcoffset(self, value):
            raise AssertionError("Untrusted timezone must not be evaluated")

    with pytest.raises(TypeError, match="fixed timezone or ZoneInfo"):
        encode_value(datetime(2026, 1, 1, tzinfo=CustomZone()))


def test_logical_timezone_conversion_overflow_is_visible():
    value = datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=1)))
    with pytest.raises(OverflowError):
        encode_value(value, profile=Profile.LOGICAL)
