from dataclasses import replace

import pytest

from pipewhy.formats.pandas_schema import PandasField, PandasLimits, PandasSchema
from pipewhy.model.tables import NULL_ID


def schema():
    return PandasSchema(
        (
            PandasField(7, "amount", "Int64"),
            PandasField(9, "café", "string-python", True),
        )
    )


def test_explicit_descriptor_round_trip_and_identity():
    original = schema()
    descriptor = {
        "format": "pipewhy.pandas-schema",
        "version": 1,
        "index_policy": "exclude-v1",
        "fields": [
            {"id": 7, "name": "amount", "dtype": "Int64", "nullable": False},
            {"id": 9, "name": "café", "dtype": "string-python", "nullable": True},
        ],
    }
    assert original.descriptor == descriptor
    assert PandasSchema.from_descriptor(descriptor) == original
    assert PandasSchema.from_descriptor(descriptor).identity == original.identity
    changed = PandasSchema(
        (replace(original.fields[0], nullable=True), original.fields[1])
    )
    assert changed.identity != original.identity
    descriptor["fields"][0]["name"] = "changed"
    assert original.fields[0].name == "amount"


@pytest.mark.parametrize("field_id", [True, -1, NULL_ID, 1.5, "1"])
def test_field_rejects_invalid_identifiers(field_id):
    with pytest.raises(ValueError):
        PandasField(field_id, "amount", "Int64")


@pytest.mark.parametrize("name", ["", None, 4])
def test_field_rejects_empty_or_nonstring_names(name):
    with pytest.raises(ValueError):
        PandasField(1, name, "string-python")


def test_field_rejects_non_utf8_text():
    with pytest.raises(UnicodeEncodeError):
        PandasField(1, "\ud800", "string-python")


@pytest.mark.parametrize("kind", ["category", "uint32", "decimal", "string", 1, None])
def test_field_rejects_unqualified_types(kind):
    with pytest.raises(ValueError):
        PandasField(1, "amount", kind)


@pytest.mark.parametrize("nullable", [0, 1, None, "false"])
def test_field_requires_explicit_boolean_null_policy(nullable):
    with pytest.raises(ValueError):
        PandasField(1, "amount", "Int64", nullable)


@pytest.mark.parametrize(
    "fields",
    [
        (),
        [],
        (1,),
        (PandasField(1, "a", "string-python"), PandasField(1, "b", "string-python")),
        (PandasField(1, "a", "string-python"), PandasField(2, "a", "string-python")),
    ],
)
def test_schema_rejects_invalid_or_ambiguous_fields(fields):
    with pytest.raises(ValueError):
        PandasSchema(fields)


@pytest.mark.parametrize(
    "descriptor",
    [
        None,
        [],
        {1: 2},
        {},
        {
            "format": "pipewhy.pandas-schema",
            "version": True,
            "index_policy": "exclude-v1",
            "fields": [],
        },
        {"format": "other", "version": 1, "index_policy": "exclude-v1", "fields": []},
        {
            "format": "pipewhy.pandas-schema",
            "version": 1,
            "index_policy": "exclude-v1",
            "fields": {},
        },
        {
            "format": "pipewhy.pandas-schema",
            "version": 1,
            "index_policy": "exclude-v1",
            "fields": [None],
        },
        {
            "format": "pipewhy.pandas-schema",
            "version": 1,
            "index_policy": "exclude-v1",
            "fields": [{1: 2}],
        },
        {
            "format": "pipewhy.pandas-schema",
            "version": 1,
            "fields": [{"id": 1, "name": "a", "dtype": "string-python"}],
        },
    ],
)
def test_descriptor_rejects_invalid_shapes(descriptor):
    with pytest.raises(ValueError):
        PandasSchema.from_descriptor(descriptor)


@pytest.mark.parametrize("position", range(6))
@pytest.mark.parametrize("invalid", [True, 0, -1, 2**63, "1", None])
def test_limits_reject_invalid_values_in_every_position(position, invalid):
    values = [1] * 6
    values[position] = invalid
    with pytest.raises(ValueError):
        PandasLimits(*values)


def test_limits_accept_signed_64_bit_boundary():
    assert PandasLimits(*([2**63 - 1] * 6)).staged_bytes == 2**63 - 1


def test_index_policy_and_nonnullable_integer_are_explicit():
    with pytest.raises(ValueError, match="index policy"):
        replace(schema(), index_policy="include")
    with pytest.raises(ValueError, match="null policy"):
        PandasField(1, "amount", "int64", True)
