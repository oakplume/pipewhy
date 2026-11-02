from array import array

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize.scalars import MISSING, TypeCode, encode_value


@pytest.mark.parametrize("profile", list(Profile))
def test_missing_and_null_have_distinct_type_domains(profile):
    missing = encode_value(MISSING, profile=profile)
    null = encode_value(None, profile=profile)
    assert missing.kind == 0
    assert null.kind == 1
    assert missing.kind is TypeCode.MISSING
    assert null.kind is TypeCode.NULL
    assert missing.words == array("Q")
    assert null.words == array("Q")


def test_unknown_profile_is_rejected_even_for_empty_payload():
    with pytest.raises(ValueError):
        encode_value(None, profile="future")


def test_unsupported_object_is_not_coerced_or_pickled():
    with pytest.raises(TypeError, match="Unsupported normalization type: object"):
        encode_value(object())


@pytest.mark.parametrize(
    "value,kind,word",
    [
        (False, 2, 0),
        (True, 2, 1),
        (0, 4, 0),
        (1, 4, 1),
        (-1, 3, 18446744073709551615),
        (-9223372036854775808, 3, 9223372036854775808),
        (9223372036854775807, 4, 9223372036854775807),
        (18446744073709551615, 4, 18446744073709551615),
    ],
)
@pytest.mark.parametrize("profile", list(Profile))
def test_integer_and_bool_golden_words(value, kind, word, profile):
    encoded = encode_value(value, profile=profile)
    assert int(encoded.kind) == kind
    assert encoded.words.tolist() == [word]
    assert encoded.words.typecode == "Q"


@pytest.mark.parametrize("value", [-9223372036854775809, 18446744073709551616])
def test_integer_overflow_is_not_truncated(value):
    with pytest.raises(OverflowError, match="int64/uint64"):
        encode_value(value)


def test_scalar_subclasses_are_not_implicitly_coerced():
    class SourceInteger(int):
        """A source-specific type requires adapter-defined schema semantics."""

    with pytest.raises(TypeError, match="SourceInteger"):
        encode_value(SourceInteger(2))


@pytest.mark.parametrize(
    "value,kind,words",
    [
        ("", 6, [0]),
        (b"", 7, [0]),
        ("a", 6, [1, 0x61]),
        (b"a\x00", 7, [2, 0x61]),
        (b"abcdefghi", 7, [9, 0x6867666564636261, 0x69]),
        ("e\u0301", 6, [3, 0x81CC65]),
        ("\u00e9", 6, [2, 0xA9C3]),
        ("\U0001f42e", 6, [4, 0xAE909FF0]),
        (b"\xff", 7, [1, 0xFF]),
    ],
)
def test_strict_text_and_byte_golden_words(value, kind, words):
    encoded = encode_value(value)
    assert int(encoded.kind) == kind
    assert encoded.words.tolist() == words


def test_logical_text_canonicalizes_only_nfc():
    assert encode_value("e\u0301", profile=Profile.LOGICAL) == encode_value(
        "\u00e9", profile=Profile.LOGICAL
    )
    assert encode_value("e\u0301") != encode_value("\u00e9")
    assert encode_value(" A ", profile=Profile.LOGICAL) != encode_value(
        "a", profile=Profile.LOGICAL
    )
    assert encode_value(b"e\xcc\x81", profile=Profile.LOGICAL) != encode_value(
        b"\xc3\xa9", profile=Profile.LOGICAL
    )


@pytest.mark.parametrize("profile", list(Profile))
def test_unpaired_surrogate_is_not_replaced(profile):
    with pytest.raises(UnicodeEncodeError):
        encode_value("\ud800", profile=profile)


def test_empty_present_values_are_not_absence():
    encoded = [encode_value(value) for value in (MISSING, None, False, 0, "", b"")]
    assert len({item.kind for item in encoded}) == 6
