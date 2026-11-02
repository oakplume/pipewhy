from array import array
from dataclasses import FrozenInstanceError
from hashlib import blake2b, sha256

import pytest

from pipewhy.fingerprint.records import (
    ALGORITHM_ID,
    FingerprintContext,
    Mode,
    record_contribution,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import EncodedRecord, encode_record

SCHEMA = sha256(b"source schema: field 0 uint64, field 5 UTF-8").hexdigest()
DESCRIPTOR = (
    b"pipewhy.fingerprint\x00blake2b-sum256-v1\x00wire=1\x00record=c2-v1"
    b"\x00digest=32\x00sum=mod2^256\x00count=uint64\x00ordered=global-position"
)


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_record_contribution_matches_independent_byte_framing(profile, mode):
    context = FingerprintContext(SCHEMA, profile.identity, mode)
    record = encode_record([(5, "ab"), (0, 42)], profile=profile)
    header = (
        DESCRIPTOR
        + bytes([0])
        + bytes.fromhex(profile.identity)
        + bytes.fromhex(SCHEMA)
        + bytes([int(mode == Mode.ORDERED)])
    )
    expected_words = [1, 2, 2, 0, 4, 1, 42, 5, 6, 2, 2, 25185]
    payload = b"".join(word.to_bytes(8, "little") for word in expected_words)
    position = 7 if mode == Mode.ORDERED else None
    message = (
        header + (bytes([7]) + bytes(7) if position is not None else b"") + payload
    )
    expected = blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest()
    assert record_contribution(record, context, position=position) == int.from_bytes(
        expected, "little"
    )
    assert context.header == header
    assert context.identity == sha256(header).hexdigest()
    assert ALGORITHM_ID == sha256(DESCRIPTOR).hexdigest()


def test_published_blake2b_abc_vector_from_rfc7693_appendix_a():
    assert blake2b(b"abc").hexdigest() == (
        "ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d1"
        "7d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923"
    )


@pytest.mark.parametrize(
    "identifier", ["", "a" * 63, "a" * 65, "A" * 64, "g" * 64, None, 1]
)
def test_context_rejects_invalid_full_identities(identifier):
    with pytest.raises(ValueError, match="full lowercase SHA-256"):
        FingerprintContext(identifier)
    with pytest.raises(ValueError, match="full lowercase SHA-256"):
        FingerprintContext(SCHEMA, identifier)


def test_context_is_immutable_and_mode_is_validated():
    context = FingerprintContext(SCHEMA, mode="ordered")
    assert context.mode is Mode.ORDERED
    with pytest.raises(FrozenInstanceError):
        setattr(context, "schema_id", "0" * 64)
    with pytest.raises(ValueError):
        FingerprintContext(SCHEMA, mode="unknown")


def test_every_context_dimension_separates_identical_words():
    record = encode_record([(0, 42)])
    original = FingerprintContext(SCHEMA)
    other_schema = FingerprintContext("0" * 64)
    ordered = FingerprintContext(SCHEMA, mode=Mode.ORDERED)
    logical = FingerprintContext(SCHEMA, Profile.LOGICAL.identity)
    logical_record = encode_record([(0, 42)], profile=Profile.LOGICAL)
    assert record.words == logical_record.words
    contributions = [
        record_contribution(record, original),
        record_contribution(record, other_schema),
        record_contribution(record, ordered, position=0),
        record_contribution(logical_record, logical),
    ]
    assert len(set(contributions)) == 4
    with pytest.raises(ValueError, match="profiles are incompatible"):
        record_contribution(record, logical)


@pytest.mark.parametrize("position", [None, -1, True, 0.5, NULL_ID, NULL_ID + 1])
def test_ordered_position_requires_an_exact_supported_offset(position):
    with pytest.raises(ValueError, match="Ordered position"):
        record_contribution(
            encode_record([]),
            FingerprintContext(SCHEMA, mode=Mode.ORDERED),
            position=position,
        )


def test_multiset_has_no_position_and_ordered_position_changes_contribution():
    record = encode_record([])
    with pytest.raises(ValueError, match="do not accept positions"):
        record_contribution(record, FingerprintContext(SCHEMA), position=0)
    context = FingerprintContext(SCHEMA, mode=Mode.ORDERED)
    assert record_contribution(record, context, position=0) != record_contribution(
        record, context, position=1
    )
    assert record_contribution(record, context, position=NULL_ID - 1) >= 0


@pytest.mark.parametrize(
    "words,message",
    [
        ([], "Unsupported C2 record header"),
        ([2, 2, 0], "Unsupported C2 record header"),
        ([1, 3, 0], "Unsupported C2 record header"),
        ([1, 2, 1], "field header"),
        ([1, 2, 1, NULL_ID, 0, 0], "field IDs"),
        ([1, 2, 2, 0, 0, 0, 0, 1, 0], "field IDs"),
        ([1, 2, 1, 0, 255, 0], "not a valid TypeCode"),
        ([1, 2, 1, 0, 4, 2, 42], "payload exceeds"),
        ([1, 2, 0, 99], "trailing words"),
    ],
)
def test_malformed_c2_records_fail_before_returning_contributions(words, message):
    record = EncodedRecord(Profile.STRICT.identity, array("Q", words))
    with pytest.raises(ValueError, match=message):
        record_contribution(record, FingerprintContext(SCHEMA))


def test_signed_word_buffers_are_not_reinterpreted_as_uint64():
    record = EncodedRecord(Profile.STRICT.identity, array("q", [1, 2, 0]))
    with pytest.raises(TypeError, match="must be uint64"):
        record_contribution(record, FingerprintContext(SCHEMA))
