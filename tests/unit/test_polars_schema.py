from dataclasses import replace

import pytest

from pipewhy.formats.polars_schema import PolarsField, PolarsLimits, PolarsSchema
from pipewhy.model.tables import NULL_ID


def schema():
    return PolarsSchema(
        (
            PolarsField(7, "amount", "int64"),
            PolarsField(9, "café", "string", True),
        )
    )


def test_explicit_descriptor_round_trip_and_identity():
    original = schema()
    descriptor = {
        "format": "pipewhy.polars-schema",
        "version": 1,
        "fields": [
            {"id": 7, "name": "amount", "dtype": "int64", "nullable": False},
            {"id": 9, "name": "café", "dtype": "string", "nullable": True},
        ],
    }
    assert original.descriptor == descriptor
    assert PolarsSchema.from_descriptor(descriptor) == original
    assert PolarsSchema.from_descriptor(descriptor).identity == original.identity
    changed = PolarsSchema(
        (replace(original.fields[0], nullable=True), original.fields[1])
    )
    assert changed.identity != original.identity
    descriptor["fields"][0]["name"] = "changed"
    assert original.fields[0].name == "amount"


@pytest.mark.parametrize("field_id", [True, -1, NULL_ID, 1.5, "1"])
def test_field_rejects_invalid_identifiers(field_id):
    with pytest.raises(ValueError):
        PolarsField(field_id, "amount", "int64")


@pytest.mark.parametrize("name", ["", None, 4])
def test_field_rejects_empty_or_nonstring_names(name):
    with pytest.raises(ValueError):
        PolarsField(1, name, "string")


def test_field_rejects_non_utf8_text():
    with pytest.raises(UnicodeEncodeError):
        PolarsField(1, "\ud800", "string")


@pytest.mark.parametrize("kind", ["boolean", "uint64", "decimal", "binary", 1, None])
def test_field_rejects_unqualified_types(kind):
    with pytest.raises(ValueError):
        PolarsField(1, "amount", kind)


@pytest.mark.parametrize("nullable", [0, 1, None, "false"])
def test_field_requires_explicit_boolean_null_policy(nullable):
    with pytest.raises(ValueError):
        PolarsField(1, "amount", "int64", nullable)


@pytest.mark.parametrize(
    "fields",
    [
        (),
        [],
        (1,),
        (PolarsField(1, "a", "string"), PolarsField(1, "b", "string")),
        (PolarsField(1, "a", "string"), PolarsField(2, "a", "string")),
    ],
)
def test_schema_rejects_invalid_or_ambiguous_fields(fields):
    with pytest.raises(ValueError):
        PolarsSchema(fields)


@pytest.mark.parametrize(
    "descriptor",
    [
        None,
        [],
        {1: 2},
        {},
        {
            "format": "pipewhy.polars-schema",
            "version": True,
            "fields": [],
        },
        {"format": "other", "version": 1, "fields": []},
        {
            "format": "pipewhy.polars-schema",
            "version": 1,
            "fields": {},
        },
        {
            "format": "pipewhy.polars-schema",
            "version": 1,
            "fields": [None],
        },
        {
            "format": "pipewhy.polars-schema",
            "version": 1,
            "fields": [{1: 2}],
        },
        {
            "format": "pipewhy.polars-schema",
            "version": 1,
            "fields": [{"id": 1, "name": "a", "dtype": "string"}],
        },
    ],
)
def test_descriptor_rejects_invalid_shapes(descriptor):
    with pytest.raises(ValueError):
        PolarsSchema.from_descriptor(descriptor)


@pytest.mark.parametrize("position", range(6))
@pytest.mark.parametrize("invalid", [True, 0, -1, 2**63, "1", None])
def test_limits_reject_invalid_values_in_every_position(position, invalid):
    values = [1] * 6
    values[position] = invalid
    with pytest.raises(ValueError):
        PolarsLimits(*values)


def test_limits_accept_signed_64_bit_boundary():
    assert PolarsLimits(*([2**63 - 1] * 6)).staged_bytes == 2**63 - 1
