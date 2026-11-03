from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from contextlib import contextmanager
from io import BytesIO

import pytest

from pipewhy.formats import (
    JsonDocumentLimits,
    JsonDocumentReadError,
    JsonDocumentSchema,
    JsonField,
    iter_json_document_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record

FIELDS = (
    JsonField(0, "name", "text"),
    JsonField(1, "amount", "decimal"),
    JsonField(2, "optional", "boolean", required=False, nullable=True),
)
LIMITS = JsonDocumentLimits(4096, 4096, 256, 8, 2, 1024, 100, 32, 100)


def read(
    tmp_path,
    payload,
    *,
    framing="object",
    limits=LIMITS,
    fields=FIELDS,
    profile="strict-v1",
):
    path = tmp_path / "input.json"
    path.write_bytes(payload)
    schema = JsonDocumentSchema(fields, framing)
    return list(
        iter_json_document_batches(
            path,
            sha256_hex=sha256(payload).hexdigest(),
            schema=schema,
            limits=limits,
            profile=profile,
        )
    )


def values(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


def test_pretty_printed_object_and_array_map_to_independent_values(tmp_path):
    obj = b'{\n "name": "a",\n "amount": 1.20,\n "optional": null\n}'
    expected = encode_record([(0, "a"), (1, Decimal("1.20")), (2, None)])
    assert values(read(tmp_path, obj)) == [tuple(expected.words)]
    array = b'[{"name":"a","amount":1.20,"optional":null}, {"name":"b","amount":2}]'
    expected_second = encode_record([(0, "b"), (1, Decimal("2"))])
    assert values(read(tmp_path, array, framing="array")) == [
        tuple(expected.words),
        tuple(expected_second.words),
    ]
    assert read(tmp_path, b"[]", framing="array") == []


@pytest.mark.parametrize(
    "payload,framing,reason",
    [
        (b"", "object", "JSON_MALFORMED_INPUT"),
        (b"\xef\xbb\xbf{}", "object", "JSON_UNEXPECTED_BOM"),
        (b"\xff", "object", "JSON_MALFORMED_INPUT"),
        (b"[]", "object", "JSON_FRAMING_MISMATCH"),
        (b"{}", "array", "JSON_FRAMING_MISMATCH"),
        (b"[null]", "array", "JSON_OBJECT_REQUIRED"),
        (b'{"name":"a","name":"b","amount":1}', "object", "JSON_DUPLICATE_FIELD"),
        (b'{"name":"a","amount":1,"extra":0}', "object", "JSON_UNKNOWN_FIELD"),
        (b'{"name":"a"}', "object", "JSON_MISSING_FIELD"),
        (b'{"name":null,"amount":1}', "object", "JSON_NULL_NOT_ALLOWED"),
        (b'{"name":"a","amount":NaN}', "object", "JSON_INVALID_VALUE"),
        (b'{"name":"a","amount":true}', "object", "JSON_INVALID_VALUE"),
        (b'{"name":"a","amount":[]}', "object", "JSON_NESTED_UNSUPPORTED"),
        (b'[{"name":"a","amount":{}}]', "array", "JSON_NESTED_UNSUPPORTED"),
        (b'{"name":"\\ud800","amount":1}', "object", "JSON_MALFORMED_INPUT"),
        (b"{} {}", "object", "JSON_MALFORMED_INPUT"),
    ],
)
def test_invalid_document_fails_with_sanitized_reason(
    tmp_path, payload, framing, reason
):
    with pytest.raises(JsonDocumentReadError) as error:
        read(tmp_path, payload, framing=framing)
    assert error.value.reason == reason
    assert "amount" not in str(error.value)


@pytest.mark.parametrize(
    "change,payload,framing,reason",
    [
        (
            {"document_bytes": 4},
            b'{"name":"a","amount":1}',
            "object",
            "JSON_DOCUMENT_LIMIT",
        ),
        (
            {"source_bytes": 2},
            b'{"name":"a","amount":1}',
            "object",
            "JSON_SOURCE_LIMIT",
        ),
        (
            {"field_bytes": 6},
            b'{"name":"longer-name","amount":1}',
            "object",
            "JSON_FIELD_LIMIT",
        ),
        (
            {"number_bytes": 2},
            b'{"name":"a","amount":123}',
            "object",
            "JSON_NUMBER_LIMIT",
        ),
        (
            {"decimal_exponent": 2},
            b'{"name":"a","amount":1e3}',
            "object",
            "JSON_NUMBER_LIMIT",
        ),
        (
            {"batch_words": 1},
            b'{"name":"a","amount":1}',
            "object",
            "JSON_RECORD_WORD_LIMIT",
        ),
        (
            {"max_records": 1},
            b'[{"name":"a","amount":1},{"name":"b","amount":2}]',
            "array",
            "JSON_RECORD_COUNT_LIMIT",
        ),
    ],
)
def test_explicit_document_limits(tmp_path, change, payload, framing, reason):
    with pytest.raises(JsonDocumentReadError) as error:
        read(tmp_path, payload, framing=framing, limits=replace(LIMITS, **change))
    assert error.value.reason == reason


def test_schema_identity_includes_framing_and_field_policy():
    object_schema, array_schema = JsonDocumentSchema(
        FIELDS, "object"
    ), JsonDocumentSchema(FIELDS, "array")
    assert object_schema.identity != array_schema.identity
    assert object_schema.identity == JsonDocumentSchema(FIELDS, "object").identity
    with pytest.raises(ValueError, match="framing"):
        JsonDocumentSchema(FIELDS, "auto")
    with pytest.raises(ValueError):
        replace(LIMITS, document_bytes=0)


def test_batching_and_normalization_profiles_preserve_typed_semantics(tmp_path):
    payload = b'[{"name":"a","amount":1.20},{"name":"a","amount":1.2},{"name":"a","amount":1.20}]'
    strict = read(
        tmp_path, payload, framing="array", limits=replace(LIMITS, batch_records=1)
    )
    logical = read(tmp_path, payload, framing="array", profile="logical-v1")
    assert len(strict) == 3
    strict_records, logical_records = values(strict), values(logical)
    assert strict_records[0] == strict_records[2] != strict_records[1]
    assert logical_records[0] == logical_records[1] == logical_records[2]


def test_changed_source_after_provisional_batch_fails(tmp_path):
    path = tmp_path / "input.json"
    payload = b'[{"name":"a","amount":1},{"name":"b","amount":2}]'
    path.write_bytes(payload)
    reader = iter_json_document_batches(
        path,
        sha256_hex=sha256(payload).hexdigest(),
        schema=JsonDocumentSchema(FIELDS, "array"),
        limits=replace(LIMITS, batch_records=1),
    )
    next(reader)
    path.write_bytes(payload.replace(b'"b"', b'"c"'))
    with pytest.raises(JsonDocumentReadError, match="JSON_SOURCE_CHANGED"):
        list(reader)


def test_custom_source_can_return_short_reads_without_truncation():
    payload = b'{"name":"a","amount":1}'

    class ShortReads(BytesIO):
        def read(self, size=-1):
            return super().read(min(size, 3))

    @contextmanager
    def open_checked(digest, limit):
        assert sha256(payload).hexdigest() == digest and len(payload) <= limit
        with ShortReads(payload) as stream:
            yield stream

    (batch,) = iter_json_document_batches(
        open_checked,
        sha256_hex=sha256(payload).hexdigest(),
        schema=JsonDocumentSchema(FIELDS, "object"),
        limits=LIMITS,
    )
    assert values([batch]) == [
        tuple(encode_record([(0, "a"), (1, Decimal("1"))]).words)
    ]


def test_missing_or_wrong_version_does_not_become_empty_success(tmp_path):
    path = tmp_path / "input.json"
    path.write_bytes(b"{}")
    schema = JsonDocumentSchema(FIELDS, "object")
    with pytest.raises(JsonDocumentReadError, match="JSON_SOURCE_VERSION_MISMATCH"):
        list(
            iter_json_document_batches(
                path, sha256_hex="0" * 64, schema=schema, limits=LIMITS
            )
        )
    path.unlink()
    with pytest.raises(JsonDocumentReadError, match="JSON_SOURCE_UNAVAILABLE"):
        list(
            iter_json_document_batches(
                path, sha256_hex="0" * 64, schema=schema, limits=LIMITS
            )
        )


def test_deeply_nested_documents_are_rejected_before_recursive_decoding(tmp_path):
    payload = b'{"amount":' + b"[" * 3000 + b"0" + b"]" * 3000 + b"}"
    with pytest.raises(JsonDocumentReadError, match="JSON_NESTED_UNSUPPORTED"):
        read(
            tmp_path,
            payload,
            limits=replace(LIMITS, source_bytes=10000, document_bytes=10000),
        )
