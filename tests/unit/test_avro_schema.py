from dataclasses import fields, replace
from typing import cast
import json

import pytest

from pipewhy.formats.avro_schema import AvroField, AvroLimits, AvroSchema
from pipewhy.model.tables import NULL_ID

WRITER = {
    "type": "record",
    "name": "Orders",
    "namespace": "example.orders",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "label", "type": ["null", "string"]},
    ],
}


def schema(writer=WRITER, selected=None, codecs=("null", "deflate")):
    return AvroSchema(
        json.dumps(writer),
        selected or (AvroField(1, "id", "long"), AvroField(2, "label", "string", True)),
        codecs,
    )


def test_identity_is_stable_and_binds_writer_fields_selection_and_codec():
    first = schema()
    assert AvroSchema.from_descriptor(first.descriptor) == first
    assert schema(dict(reversed(list(WRITER.items())))).identity == first.identity
    assert schema(selected=(AvroField(1, "id", "long"),)).identity != first.identity
    assert schema(codecs=("null",)).identity != first.identity
    reversed_union = {
        **WRITER,
        "fields": [WRITER["fields"][0], {"name": "label", "type": ["string", "null"]}],
    }
    assert schema(reversed_union).identity != first.identity
    assert len(first.identity) == 64


@pytest.mark.parametrize("value", [-1, NULL_ID, True, 1.0])
def test_field_ids_are_valid_non_sentinel_integers(value):
    with pytest.raises(ValueError):
        AvroField(value, "id", "long")


@pytest.mark.parametrize("name", ["", "0field", "a.b", "é", None])
def test_field_names_follow_avro_rules(name):
    with pytest.raises(ValueError):
        AvroField(1, name, "long")


@pytest.mark.parametrize(
    "kind,nullable", [("int", False), ("string", 1), (None, False)]
)
def test_field_type_and_nullability_are_explicit(kind, nullable):
    with pytest.raises(ValueError):
        AvroField(1, "id", kind, nullable)


@pytest.mark.parametrize(
    "change",
    [
        {"type": "array"},
        {"name": "invalid-name"},
        {"namespace": "bad-namespace"},
        {"doc": 2},
        {"fields": []},
        {"fields": {}},
        {"aliases": ["other"]},
        {"fields": [{"name": "id", "type": "int"}]},
        {"fields": [{"name": "id", "type": ["null", "long", "string"]}]},
        {"fields": [{"name": "id", "type": ["null", "null"]}]},
        {"fields": [{"name": "id", "type": "long", "default": 1}]},
        {"fields": [{"name": "id", "type": "long"}, {"name": "id", "type": "long"}]},
        {"fields": [None]},
        {"fields": [{"name": "invalid-name", "type": "long"}]},
        {
            "fields": [
                {
                    "name": "id",
                    "type": {"type": "long", "logicalType": "timestamp-millis"},
                }
            ]
        },
    ],
)
def test_writer_schema_rejects_unsupported_constructs(change):
    with pytest.raises(ValueError):
        schema({**WRITER, **change})


@pytest.mark.parametrize(
    "text", ['{"type":"record","type":"record"}', "{", "null", "NaN"]
)
def test_writer_json_rejects_duplicates_and_invalid_documents(text):
    with pytest.raises(ValueError):
        AvroSchema(text, (AvroField(1, "id", "long"),), ("null",))


@pytest.mark.parametrize(
    "selected,codecs",
    [
        ((), ("null",)),
        ((AvroField(1, "missing", "long"),), ("null",)),
        ((AvroField(1, "id", "string"),), ("null",)),
        ((AvroField(1, "id", "long", True),), ("null",)),
        (
            (AvroField(1, "id", "long"), AvroField(1, "label", "string", True)),
            ("null",),
        ),
        ((AvroField(1, "id", "long"), AvroField(2, "id", "long")), ("null",)),
        ((AvroField(1, "id", "long"),), ()),
        ((AvroField(1, "id", "long"),), ("snappy",)),
        ((AvroField(1, "id", "long"),), ("null", "null")),
    ],
)
def test_selection_and_codec_policy_fail_closed(selected, codecs):
    with pytest.raises(ValueError):
        AvroSchema(json.dumps(WRITER), selected, codecs)


@pytest.mark.parametrize(
    "mutation",
    [
        {"format": "other"},
        {"version": True},
        {"version": 2},
        {"writer_schema": "record"},
        {"fields": None},
        {"codecs": None},
        {"fields": [None]},
        {"fields": [{"id": 1}]},
    ],
)
def test_invalid_descriptors_are_rejected(mutation):
    with pytest.raises(ValueError):
        AvroSchema.from_descriptor({**schema().descriptor, **mutation})


def test_limits_require_positive_signed_64_bit_integers():
    valid = AvroLimits(*([10] * len(fields(AvroLimits))))
    for field in fields(valid):
        for bad in (0, -1, True, 2**63):
            with pytest.raises(ValueError):
                replace(valid, **{field.name: bad})


def test_invalid_python_inputs_fail_before_use():
    with pytest.raises(ValueError, match="JSON text"):
        AvroSchema(cast(str, None), (AvroField(1, "id", "long"),), ("null",))
    with pytest.raises(ValueError, match="AvroField"):
        AvroSchema(
            json.dumps(WRITER), cast(tuple[AvroField, ...], (object(),)), ("null",)
        )
    with pytest.raises(ValueError, match="descriptor"):
        AvroSchema.from_descriptor([])
    descriptor = schema().descriptor
    descriptor["writer_schema"] = {"not_json": object()}
    with pytest.raises(ValueError, match="writer schema descriptor"):
        AvroSchema.from_descriptor(descriptor)


def test_deeply_nested_schema_json_fails_cleanly():
    with pytest.raises(ValueError):
        AvroSchema("[" * 2000 + "]" * 2000, (AvroField(1, "id", "long"),), ("null",))


def test_legacy_deflate_compatibility_is_explicit_and_bound_to_identity():
    strict = schema()
    compatible = replace(strict, allow_apache_legacy_deflate=True)
    assert strict.allow_apache_legacy_deflate is False
    assert compatible.identity != strict.identity
    assert AvroSchema.from_descriptor(compatible.descriptor) == compatible
    with pytest.raises(ValueError, match="compatibility"):
        replace(strict, allow_apache_legacy_deflate=cast(bool, 1))
    with pytest.raises(ValueError, match="compatibility"):
        replace(schema(codecs=("null",)), allow_apache_legacy_deflate=True)
