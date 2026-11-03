from dataclasses import replace

import pytest

from pipewhy.formats.orc_schema import OrcField, OrcLimits, OrcSchema
from pipewhy.model.tables import NULL_ID


def schema():
    return OrcSchema(
        (OrcField(7, "amount", "int64"), OrcField(9, "café", "text", True))
    )


def test_explicit_descriptor_round_trip_and_identity():
    original = schema()
    descriptor = {
        "format": "pipewhy.orc-schema",
        "version": 1,
        "fields": [
            {"id": 7, "name": "amount", "type": "int64", "nullable": False},
            {"id": 9, "name": "café", "type": "text", "nullable": True},
        ],
    }
    assert original.descriptor == descriptor
    assert OrcSchema.from_descriptor(descriptor) == original
    assert OrcSchema.from_descriptor(descriptor).identity == original.identity
    changed = OrcSchema(
        (replace(original.fields[0], nullable=True), original.fields[1])
    )
    assert changed.identity != original.identity
    descriptor["fields"][0]["name"] = "changed"
    assert original.fields[0].name == "amount"


@pytest.mark.parametrize("field_id", [True, -1, NULL_ID, 1.5, "1"])
def test_field_rejects_invalid_identifiers(field_id):
    with pytest.raises(ValueError):
        OrcField(field_id, "amount", "int64")


@pytest.mark.parametrize("name", ["", None, 4])
def test_field_rejects_empty_or_nonstring_names(name):
    with pytest.raises(ValueError):
        OrcField(1, name, "text")


def test_field_rejects_non_utf8_text():
    with pytest.raises(UnicodeEncodeError):
        OrcField(1, "\ud800", "text")


@pytest.mark.parametrize("kind", ["boolean", "uint64", "decimal", "string", 1, None])
def test_field_rejects_unqualified_types(kind):
    with pytest.raises(ValueError):
        OrcField(1, "amount", kind)


@pytest.mark.parametrize("nullable", [0, 1, None, "false"])
def test_field_requires_explicit_boolean_null_policy(nullable):
    with pytest.raises(ValueError):
        OrcField(1, "amount", "int64", nullable)


@pytest.mark.parametrize(
    "fields",
    [
        (),
        [],
        (1,),
        (OrcField(1, "a", "text"), OrcField(1, "b", "text")),
        (OrcField(1, "a", "text"), OrcField(2, "a", "text")),
    ],
)
def test_schema_rejects_invalid_or_ambiguous_fields(fields):
    with pytest.raises(ValueError):
        OrcSchema(fields)


@pytest.mark.parametrize(
    "descriptor",
    [
        None,
        [],
        {1: 2},
        {},
        {"format": "pipewhy.orc-schema", "version": True, "fields": []},
        {"format": "other", "version": 1, "fields": []},
        {"format": "pipewhy.orc-schema", "version": 1, "fields": {}},
        {"format": "pipewhy.orc-schema", "version": 1, "fields": [None]},
        {"format": "pipewhy.orc-schema", "version": 1, "fields": [{1: 2}]},
        {
            "format": "pipewhy.orc-schema",
            "version": 1,
            "fields": [{"id": 1, "name": "a", "type": "text"}],
        },
    ],
)
def test_descriptor_rejects_invalid_shapes(descriptor):
    with pytest.raises(ValueError):
        OrcSchema.from_descriptor(descriptor)


@pytest.mark.parametrize("position", range(12))
@pytest.mark.parametrize("invalid", [True, 0, -1, 2**63, "1", None])
def test_limits_reject_invalid_values_in_every_position(position, invalid):
    values = [1] * 12
    values[position] = invalid
    with pytest.raises(ValueError):
        OrcLimits(*values)


def test_limits_accept_signed_64_bit_boundary():
    assert OrcLimits(*([2**63 - 1] * 12)).source_bytes == 2**63 - 1
