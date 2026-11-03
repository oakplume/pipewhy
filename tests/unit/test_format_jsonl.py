from dataclasses import replace
from decimal import Decimal
from hashlib import sha256

import pytest

from pipewhy.formats import (
    JsonlField,
    JsonlLimits,
    JsonlReadError,
    JsonlSchema,
    iter_jsonl_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record

SCHEMA = JsonlSchema(
    (
        JsonlField(0, "name", "text"),
        JsonlField(1, "amount", "decimal"),
        JsonlField(2, "flag", "boolean", required=False, nullable=True),
    )
)
LIMITS = JsonlLimits(4096, 1024, 256, 8, 2, 1024, 100, 50, 100)


def read(tmp_path, payload, *, schema=SCHEMA, limits=LIMITS, profile="strict-v1"):
    path = tmp_path / "input.jsonl"
    path.write_bytes(payload)
    return list(
        iter_jsonl_batches(
            path,
            sha256_hex=sha256(payload).hexdigest(),
            schema=schema,
            limits=limits,
            profile=profile,
        )
    )


def records(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


def test_real_records_preserve_decimal_and_distinguish_missing_from_null(tmp_path):
    data = b'{"name":"a","amount":1.20,"flag":null}\r\n{"amount":1.20,"name":"a"}'
    actual = records(read(tmp_path, data))
    expected = [
        encode_record([(0, "a"), (1, Decimal("1.20")), (2, None)]),
        encode_record([(0, "a"), (1, Decimal("1.20"))]),
    ]
    assert actual == [tuple(record.words) for record in expected]
    assert actual[0] != actual[1]
    assert read(tmp_path, b"") == []


@pytest.mark.parametrize(
    "payload,reason",
    [
        (b"\n", "JSONL_MALFORMED_INPUT"),
        (b"\xef\xbb\xbf{}\n", "JSONL_UNEXPECTED_BOM"),
        (b"\xff\n", "JSONL_MALFORMED_INPUT"),
        (b'{"name":"a","name":"b"}\n', "JSONL_DUPLICATE_FIELD"),
        (b'{"name":"a","amount":1,"extra":0}\n', "JSONL_UNKNOWN_FIELD"),
        (b'{"name":"a"}\n', "JSONL_MISSING_FIELD"),
        (b'{"name":null,"amount":1}\n', "JSONL_NULL_NOT_ALLOWED"),
        (b'{"name":"a","amount":NaN}\n', "JSONL_INVALID_VALUE"),
        (b'{"name":"a","amount":true}\n', "JSONL_INVALID_VALUE"),
        (b'{"name":"a","amount":[]}\n', "JSONL_NESTED_UNSUPPORTED"),
        (b'{"name":"a","amount":{}}\n', "JSONL_NESTED_UNSUPPORTED"),
        (b"null\n", "JSONL_OBJECT_REQUIRED"),
        (b'{"name":"a","amount":1} {}\n', "JSONL_MALFORMED_INPUT"),
        (b'{"name":"\\ud800","amount":1}\n', "JSONL_MALFORMED_INPUT"),
    ],
)
def test_invalid_records_fail_with_sanitized_categories(tmp_path, payload, reason):
    with pytest.raises(JsonlReadError) as error:
        read(tmp_path, payload)
    assert error.value.reason == reason
    assert "amount" not in str(error.value)


@pytest.mark.parametrize(
    "change,payload,reason",
    [
        ({"line_bytes": 5}, b'{"name":"a","amount":1}\n', "JSONL_LINE_LIMIT"),
        ({"field_bytes": 2}, b'{"name":"long","amount":1}\n', "JSONL_FIELD_LIMIT"),
        (
            {"max_records": 1},
            b'{"name":"a","amount":1}\n{"name":"b","amount":2}\n',
            "JSONL_RECORD_COUNT_LIMIT",
        ),
        ({"number_bytes": 2}, b'{"name":"a","amount":123}\n', "JSONL_NUMBER_LIMIT"),
        ({"decimal_exponent": 2}, b'{"name":"a","amount":1e3}\n', "JSONL_NUMBER_LIMIT"),
        ({"batch_words": 1}, b'{"name":"a","amount":1}\n', "JSONL_RECORD_WORD_LIMIT"),
        ({"source_bytes": 2}, b'{"name":"a","amount":1}\n', "JSONL_SOURCE_LIMIT"),
    ],
)
def test_explicit_resource_limits(tmp_path, change, payload, reason):
    with pytest.raises(JsonlReadError) as error:
        read(tmp_path, payload, limits=replace(LIMITS, **change))
    assert error.value.reason == reason


@pytest.mark.parametrize(
    "kind,payload,accepted",
    [
        ("int64", b'{"n":-9223372036854775808}\n', True),
        ("int64", b'{"n":9223372036854775808}\n', False),
        ("uint64", b'{"n":18446744073709551615}\n', True),
        ("uint64", b'{"n":-1}\n', False),
        ("int64", b'{"n":1.0}\n', False),
        ("boolean", b'{"n":1}\n', False),
    ],
)
def test_integer_and_boolean_types_do_not_coerce(tmp_path, kind, payload, accepted):
    schema = JsonlSchema((JsonlField(0, "n", kind),))
    if accepted:
        assert len(records(read(tmp_path, payload, schema=schema))) == 1
    else:
        with pytest.raises(JsonlReadError, match="JSONL_INVALID_VALUE"):
            read(tmp_path, payload, schema=schema)


def test_decimal_profiles_and_batch_boundaries(tmp_path):
    schema = JsonlSchema((JsonlField(0, "n", "decimal"),))
    payload = b'{"n":1.20}\n{"n":1.2}\n{"n":1.20}\n'
    strict = read(
        tmp_path, payload, schema=schema, limits=replace(LIMITS, batch_records=1)
    )
    logical = read(tmp_path, payload, schema=schema, profile="logical-v1")
    assert len(strict) == 3
    strict_records = records(strict)
    logical_records = records(logical)
    assert strict_records[0] == strict_records[2] != strict_records[1]
    assert logical_records[0] == logical_records[1] == logical_records[2]


def test_changed_source_invalidates_provisional_batches(tmp_path):
    path = tmp_path / "changing.jsonl"
    payload = b'{"name":"a","amount":1}\n{"name":"b","amount":2}\n'
    path.write_bytes(payload)
    batches = iter_jsonl_batches(
        path,
        sha256_hex=sha256(payload).hexdigest(),
        schema=SCHEMA,
        limits=replace(LIMITS, batch_records=1),
    )
    next(batches)
    path.write_bytes(payload.replace(b'"b"', b'"c"'))
    with pytest.raises(JsonlReadError, match="JSONL_SOURCE_CHANGED"):
        list(batches)


def test_source_version_and_missing_file_fail_explicitly(tmp_path):
    path = tmp_path / "input.jsonl"
    path.write_bytes(b"{}\n")
    with pytest.raises(JsonlReadError, match="JSONL_SOURCE_VERSION_MISMATCH"):
        list(
            iter_jsonl_batches(path, sha256_hex="0" * 64, schema=SCHEMA, limits=LIMITS)
        )
    path.unlink()
    with pytest.raises(JsonlReadError, match="JSONL_SOURCE_UNAVAILABLE"):
        list(
            iter_jsonl_batches(path, sha256_hex="0" * 64, schema=SCHEMA, limits=LIMITS)
        )


@pytest.mark.parametrize(
    "field",
    [
        (True, "name", "text"),
        (-1, "name", "text"),
        (0, "", "text"),
        (0, "name", "nested"),
        (0, "name", "int32"),
    ],
)
def test_invalid_field_definitions_are_rejected(field):
    with pytest.raises(ValueError):
        JsonlField(*field)


def test_schema_identity_is_stable_and_changes_with_policy():
    assert JsonlSchema(SCHEMA.fields).identity == SCHEMA.identity
    changed = JsonlSchema(
        (replace(SCHEMA.fields[0], nullable=True), *SCHEMA.fields[1:])
    )
    assert changed.identity != SCHEMA.identity
    with pytest.raises(ValueError, match="names"):
        JsonlSchema((SCHEMA.fields[0], replace(SCHEMA.fields[1], name="name")))
    with pytest.raises(ValueError, match="IDs"):
        JsonlSchema((SCHEMA.fields[0], replace(SCHEMA.fields[1], field_id=0)))
    with pytest.raises(ValueError):
        JsonlSchema(())
    with pytest.raises(ValueError):
        replace(LIMITS, number_bytes=0)


def test_escaped_delimiters_and_quoted_braces_are_scalar_text(tmp_path):
    payload = b'{"name":"[\\"{x}\\"]","amount":1}\n'
    result = records(read(tmp_path, payload))
    expected = encode_record([(0, '["{x}"]'), (1, Decimal("1"))])
    assert result == [tuple(expected.words)]


def test_field_bounds_boolean_and_invalid_configuration(tmp_path):
    text_schema = JsonlSchema((JsonlField(0, "x", "text"),))
    with pytest.raises(JsonlReadError, match="JSONL_FIELD_LIMIT"):
        read(
            tmp_path,
            b'{"x":"long"}\n',
            schema=text_schema,
            limits=replace(LIMITS, field_bytes=2),
        )
    bool_schema = JsonlSchema((JsonlField(0, "x", "boolean"),))
    expected = encode_record([(0, True)])
    assert records(read(tmp_path, b'{"x":true}\n', schema=bool_schema)) == [
        tuple(expected.words)
    ]
    with pytest.raises(JsonlReadError, match="JSONL_FIELD_COUNT_LIMIT"):
        read(
            tmp_path,
            b'{"x":true,"y":false}\n',
            schema=bool_schema,
            limits=replace(LIMITS, field_count=1),
        )
    with pytest.raises(ValueError, match="field-count"):
        read(tmp_path, b"", limits=replace(LIMITS, field_count=1))
    with pytest.raises(TypeError, match="requires"):
        read(tmp_path, b"", schema=None)


@pytest.mark.parametrize("invalid", [1, "yes", None])
def test_presence_policies_require_booleans(invalid):
    with pytest.raises(ValueError, match="boolean"):
        JsonlField(0, "x", "text", required=invalid)


def test_numeric_precision_and_width_fail_before_coercion(tmp_path):
    schema = JsonlSchema((JsonlField(0, "n", "int64"),))
    with pytest.raises(JsonlReadError, match="JSONL_INVALID_VALUE"):
        read(tmp_path, b'{"n":123456789012345678901}\n', schema=schema)
    decimal_schema = JsonlSchema((JsonlField(0, "n", "decimal"),))
    with pytest.raises(JsonlReadError, match="JSONL_NUMBER_LIMIT"):
        read(
            tmp_path,
            b'{"n":0.0001}\n',
            schema=decimal_schema,
            limits=replace(LIMITS, decimal_exponent=2),
        )


def test_normalization_failure_is_explicit_and_sanitized(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise ValueError("private source value")

    monkeypatch.setattr("pipewhy.formats.jsonl_reader.encode_record", fail)
    with pytest.raises(JsonlReadError, match="JSONL_NORMALIZATION_FAILED") as error:
        read(tmp_path, b'{"name":"secret","amount":1}\n')
    assert "secret" not in str(error.value)
