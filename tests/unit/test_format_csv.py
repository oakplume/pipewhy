from dataclasses import replace
from contextlib import contextmanager
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256

import pytest

from pipewhy.formats import (
    CsvField,
    CsvLimits,
    CsvReadError,
    CsvSchema,
    csv_field_character_limit,
    iter_csv_batches,
)
from pipewhy.formats import csv_reader
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def limits(**changes):
    base = CsvLimits(4096, 1024, 256, 16, 2, 1024, 100)
    return replace(base, **changes)


def read(tmp_path, content, schema, *, bounds=None, profile=Profile.STRICT):
    path = tmp_path / "input.csv"
    path.write_bytes(content)
    return iter_csv_batches(
        path,
        sha256_hex=sha256(content).hexdigest(),
        schema=schema,
        limits=bounds or limits(),
        profile=profile,
    )


def unpack(batches):
    return [
        tuple(batch.words[offset : offset + length])
        for batch in batches
        for offset, length in zip(batch.offsets, batch.lengths, strict=True)
    ]


def test_literal_wire_records_and_batches_are_stable(tmp_path):
    schema = CsvSchema((CsvField(0, "id", "uint64"), CsvField(1, "name", "text")))
    content = b'id,name\n5,a\n6,"b,b"\n'
    batches = list(read(tmp_path, content, schema, bounds=limits(batch_records=1)))
    assert len(batches) == 2
    assert all(batch.profile_id == Profile.STRICT.identity for batch in batches)
    assert unpack(batches) == [
        (1, 2, 2, 0, 4, 1, 5, 1, 6, 2, 1, 97),
        (1, 2, 2, 0, 4, 1, 6, 1, 6, 2, 3, 6433890),
    ]
    assert unpack(read(tmp_path, content, schema)) == unpack(batches)


def test_typed_values_nulls_and_multiline_quotes(tmp_path):
    schema = CsvSchema(
        (
            CsvField(7, "text", "text"),
            CsvField(3, "bool", "boolean"),
            CsvField(0, "integer", "int8"),
            CsvField(5, "decimal", "decimal"),
            CsvField(9, "float", "float64"),
            CsvField(4, "time", "timestamp"),
            CsvField(6, "optional", "text", True, ("NULL",)),
        )
    )
    content = b'text,bool,integer,decimal,float,time,optional\r\n"a\r\nb",true,-128,1.20,-0.0,2024-01-02T03:04:05Z,NULL\r\n'
    result = unpack(read(tmp_path, content, schema))
    expected = encode_record(
        [
            (7, "a\r\nb"),
            (3, True),
            (0, -128),
            (5, Decimal("1.20")),
            (9, -0.0),
            (4, datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
            (6, None),
        ]
    )
    assert result == [tuple(expected.words)]


@pytest.mark.parametrize(
    ("kind", "text", "expected"),
    [
        ("boolean", "false", False),
        ("int64", "-9223372036854775808", -(2**63)),
        ("uint64", "18446744073709551615", 2**64 - 1),
        ("decimal", "-0.00", Decimal("-0.00")),
        ("float64", "-0.0", -0.0),
        (
            "timestamp",
            "2024-01-02T03:04:05.123456+05:30",
            datetime(
                2024,
                1,
                2,
                3,
                4,
                5,
                123456,
                tzinfo=timezone(timedelta(hours=5, minutes=30)),
            ),
        ),
        ("timestamp", "2024-01-02T03:04:05", datetime(2024, 1, 2, 3, 4, 5)),
    ],
)
def test_supported_scalar_boundaries(tmp_path, kind, text, expected):
    schema = CsvSchema((CsvField(0, "x", kind),))
    result = unpack(read(tmp_path, f"x\n{text}\n".encode(), schema))
    assert result == [tuple(encode_record([(0, expected)]).words)]


def test_logical_profile_is_explicit_and_schema_identity_is_stable(tmp_path):
    schema = CsvSchema((CsvField(0, "name", "text"),))
    changed = CsvSchema((CsvField(0, "name", "text", True, ("NULL",)),))
    assert schema.identity == CsvSchema((CsvField(0, "name", "text"),)).identity
    assert schema.identity != changed.identity
    assert schema.identity != replace(schema, encoding="utf-8-sig").identity
    content = "name\ne\u0301\n".encode()
    strict = list(read(tmp_path, content, schema))
    logical = list(read(tmp_path, content, schema, profile=Profile.LOGICAL))
    assert strict[0].profile_id != logical[0].profile_id
    assert unpack(strict) != unpack(logical)
    assert unpack(logical) == [
        tuple(encode_record([(0, "é")], profile=Profile.LOGICAL).words)
    ]


@pytest.mark.parametrize("content", [b"name\n", b"\xef\xbb\xbfname\n"])
def test_header_only_and_explicit_bom_encoding(tmp_path, content):
    schema = CsvSchema((CsvField(0, "name", "text"),), encoding="utf-8-sig")
    assert list(read(tmp_path, content, schema)) == []


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (b"", "CSV_INVALID_HEADER"),
        (b"\n", "CSV_INVALID_HEADER"),
        (b"name,name\n", "CSV_INVALID_HEADER"),
        (b"wrong\n", "CSV_HEADER_MISMATCH"),
        (b"\xef\xbb\xbfname\n", "CSV_UNEXPECTED_BOM"),
        (b"name\n\xff\n", "CSV_MALFORMED_INPUT"),
        (b'name\n"unclosed\n', "CSV_MALFORMED_INPUT"),
        (b"name\n\n", "CSV_FIELD_COUNT"),
        (b"name\na,b\n", "CSV_FIELD_COUNT"),
        (b"name\na\r", "CSV_UNSUPPORTED_LINE_ENDING"),
    ],
)
def test_invalid_input_fails_without_returning_an_empty_success(
    tmp_path, content, reason
):
    schema = CsvSchema((CsvField(0, "name", "text"),))
    with pytest.raises(CsvReadError) as failure:
        list(read(tmp_path, content, schema))
    assert failure.value.reason == reason


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("boolean", "TRUE"),
        ("int8", "128"),
        ("int8", "-129"),
        ("uint8", "-1"),
        ("uint64", "18446744073709551616"),
        ("int64", "9" * 30),
        ("decimal", "NaN"),
        ("decimal", "1e999999999999999999999999"),
        ("float64", "1e9999"),
        ("float64", "1e-9999"),
        ("timestamp", "2024-01-01T00:00:00.1234567Z"),
        ("timestamp", "2024-01-01T00:00:00-00:00"),
        ("timestamp", "2024-01-01T00:00:00+12:99"),
        ("timestamp", "2024-02-30T00:00:00Z"),
    ],
)
def test_invalid_values_are_sanitized(tmp_path, kind, value):
    schema = CsvSchema((CsvField(4, "value", kind),))
    with pytest.raises(CsvReadError) as failure:
        list(read(tmp_path, f"value\n{value}\n".encode(), schema))
    assert failure.value.reason == "CSV_INVALID_VALUE"
    assert failure.value.field_id == 4
    assert value not in str(failure.value)


def test_configured_null_is_not_empty_and_nonnullable_null_fails(tmp_path):
    nullable = CsvSchema((CsvField(0, "value", "text", True, ("NULL",)),))
    result = unpack(read(tmp_path, b'value\n""\nNULL\n', nullable))
    assert result == [
        tuple(encode_record([(0, "")]).words),
        tuple(encode_record([(0, None)]).words),
    ]
    nonnullable = CsvSchema((CsvField(0, "value", "text", False, ("NULL",)),))
    with pytest.raises(CsvReadError, match="CSV_NULL_NOT_ALLOWED"):
        list(read(tmp_path, b"value\nNULL\n", nonnullable))


def test_quoted_and_unquoted_null_markers_match(tmp_path):
    schema = CsvSchema((CsvField(0, "value", "text", True, ("NULL",)),))
    result = unpack(read(tmp_path, b'value\n"NULL"\nNULL\n', schema))
    assert result == [tuple(encode_record([(0, None)]).words)] * 2


@pytest.mark.parametrize(
    ("content", "bounds", "reason"),
    [
        (b"x\nlong\n", limits(record_bytes=4), "CSV_RECORD_LIMIT"),
        (b"x\nlong\n", limits(field_bytes=3), "CSV_FIELD_LIMIT"),
        (b"x\na\nb\n", limits(max_records=1), "CSV_RECORD_COUNT_LIMIT"),
        (b"x\na\n", limits(batch_words=1), "CSV_RECORD_WORD_LIMIT"),
        (b"x\na\n", limits(source_bytes=3), "CSV_SOURCE_LIMIT"),
    ],
)
def test_resource_limits_fail_closed(tmp_path, content, bounds, reason):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    with pytest.raises(CsvReadError) as failure:
        list(read(tmp_path, content, schema, bounds=bounds))
    assert failure.value.reason == reason


def test_exact_record_and_utf8_field_byte_limits(tmp_path):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    assert (
        len(
            unpack(
                read(
                    tmp_path,
                    b"x\nab\n",
                    schema,
                    bounds=limits(record_bytes=3, field_bytes=2, max_records=1),
                )
            )
        )
        == 1
    )
    with pytest.raises(CsvReadError, match="CSV_FIELD_LIMIT"):
        list(read(tmp_path, "x\né\n".encode(), schema, bounds=limits(field_bytes=1)))


def test_changed_source_and_early_cancellation(tmp_path, monkeypatch):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    content = b"x\na\nb\n"
    batches = read(tmp_path, content, schema, bounds=limits(batch_records=1))
    next(batches)
    (tmp_path / "input.csv").write_bytes(b"x\na\nc\n")
    with pytest.raises(CsvReadError, match="CSV_SOURCE_CHANGED"):
        list(batches)
    handles = []
    verified = csv_reader.open_verified_source

    @contextmanager
    def record_handle(*args, **kwargs):
        with verified(*args, **kwargs) as handle:
            handles.append(handle)
            yield handle

    monkeypatch.setattr(csv_reader, "open_verified_source", record_handle)
    batches = read(tmp_path, content, schema, bounds=limits(batch_records=1))
    next(batches)
    batches.close()
    assert len(handles) == 1 and handles[0].closed


def test_word_pool_limit_creates_multiple_owned_batches(tmp_path):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    batches = list(read(tmp_path, b"x\na\nb\n", schema, bounds=limits(batch_words=9)))
    assert len(batches) == 2
    assert unpack(batches) == [
        tuple(encode_record([(0, "a")]).words),
        tuple(encode_record([(0, "b")]).words),
    ]
    assert batches[0].words is not batches[1].words


def test_missing_source_and_logical_timestamp_overflow_are_sanitized(tmp_path):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    with pytest.raises(CsvReadError) as failure:
        list(
            iter_csv_batches(
                tmp_path / "missing",
                sha256_hex=sha256(b"").hexdigest(),
                schema=schema,
                limits=limits(),
            )
        )
    assert failure.value.reason == "CSV_SOURCE_UNAVAILABLE"
    path = tmp_path / "input.csv"
    path.write_bytes(b"x\na\n")
    with pytest.raises(CsvReadError) as failure:
        list(
            iter_csv_batches(
                path,
                sha256_hex=sha256(b"different").hexdigest(),
                schema=schema,
                limits=limits(),
            )
        )
    assert failure.value.reason == "CSV_SOURCE_VERSION_MISMATCH"
    with pytest.raises(CsvReadError) as failure:
        list(
            iter_csv_batches(
                path, sha256_hex="invalid-digest", schema=schema, limits=limits()
            )
        )
    assert failure.value.reason == "CSV_SOURCE_INVALID_CONFIGURATION"
    assert "invalid-digest" not in str(failure.value)
    schema = CsvSchema((CsvField(0, "x", "timestamp"),))
    with pytest.raises(CsvReadError) as failure:
        list(
            read(
                tmp_path,
                b"x\n0001-01-01T00:00:00+23:59\n",
                schema,
                profile=Profile.LOGICAL,
            )
        )
    assert failure.value.reason == "CSV_NORMALIZATION_FAILED"


def test_leading_zero_integer_is_accepted_without_python_digit_limit(tmp_path):
    schema = CsvSchema((CsvField(0, "x", "uint8"),))
    result = unpack(read(tmp_path, b"x\n" + b"0" * 200 + b"\n", schema))
    assert result == [tuple(encode_record([(0, 0)]).words)]


def test_oversized_header_and_schema_field_count_fail(tmp_path):
    schema = CsvSchema((CsvField(0, "long", "text"),))
    with pytest.raises(CsvReadError, match="CSV_FIELD_LIMIT"):
        list(read(tmp_path, b"long\na\n", schema, bounds=limits(field_bytes=3)))
    schema = CsvSchema((CsvField(0, "a", "text"), CsvField(1, "b", "text")))
    with pytest.raises(ValueError, match="field-count limit"):
        list(read(tmp_path, b"a,b\n", schema, bounds=limits(field_count=1)))
    schema = CsvSchema((CsvField(0, "a", "text"),))
    with pytest.raises(CsvReadError, match="CSV_FIELD_COUNT_LIMIT"):
        list(read(tmp_path, b"a,b\n", schema, bounds=limits(field_count=1)))
    with pytest.raises(CsvReadError, match="CSV_FIELD_COUNT_LIMIT"):
        list(read(tmp_path, b"a\nx,y\n", schema, bounds=limits(field_count=1)))


@pytest.mark.parametrize(
    ("args", "message"),
    [
        ((0, "", "text", False, ()), "names"),
        ((0, "x", "text", 1, ()), "null policy"),
        ((0, "x", "text", True, ["NULL"]), "null policy"),
        ((0, "x", "text", True, (None,)), "markers must be strings"),
        ((0, "x", "text", True, ("NULL", "NULL")), "markers must be unique"),
    ],
)
def test_field_configuration_rejects_invalid_values(args, message):
    with pytest.raises(ValueError, match=message):
        CsvField(*args)


@pytest.mark.parametrize("fields", [(), [], ("invalid",)])
def test_schema_rejects_missing_mutable_or_invalid_fields(fields):
    with pytest.raises(ValueError):
        CsvSchema(fields)


def test_invalid_configuration_and_field_limit(tmp_path):
    with pytest.raises(ValueError, match="positive integers"):
        limits(batch_words=0)
    with pytest.raises(ValueError, match="field ID"):
        CsvField(NULL_ID, "x", "text")
    with pytest.raises(ValueError, match="field type"):
        CsvField(0, "x", "unsupported")
    with pytest.raises(ValueError, match="unique"):
        CsvSchema((CsvField(0, "x", "text"), CsvField(1, "x", "text")))
    with pytest.raises(ValueError, match="unique"):
        CsvSchema((CsvField(0, "x", "text"), CsvField(0, "y", "text")))
    with pytest.raises(ValueError, match="encoding"):
        CsvSchema((CsvField(0, "x", "text"),), encoding="latin-1")
    schema = CsvSchema((CsvField(0, "x", "text"),))
    with pytest.raises(ValueError, match="interpreter field limit"):
        list(
            read(
                tmp_path,
                b"x\na\n",
                schema,
                bounds=limits(field_bytes=csv_field_character_limit() + 1),
            )
        )


def test_reader_does_not_change_interpreter_csv_limit(tmp_path):
    original = csv.field_size_limit()
    schema = CsvSchema((CsvField(0, "x", "text"),))
    assert len(list(read(tmp_path, b"x\na\n", schema))) == 1
    assert csv.field_size_limit() == original


def test_interpreter_field_overflow_is_reported_as_a_limit(tmp_path):
    maximum = csv_field_character_limit()
    schema = CsvSchema((CsvField(0, "x", "text"),))
    content = b"x\n" + b"a" * (maximum + 1) + b"\n"
    bounds = limits(
        source_bytes=len(content), record_bytes=maximum + 2, field_bytes=maximum
    )
    with pytest.raises(CsvReadError) as failure:
        list(read(tmp_path, content, schema, bounds=bounds))
    assert failure.value.reason == "CSV_FIELD_LIMIT"
