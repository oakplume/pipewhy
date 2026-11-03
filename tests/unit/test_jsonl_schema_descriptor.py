from copy import deepcopy
from hashlib import sha256

import pytest

from pipewhy.formats import JsonlField, JsonlSchema


def descriptor():
    return {
        "format": "pipewhy.jsonl-schema",
        "version": 1,
        "fields": [
            {"id": 7, "name": "x", "type": "text", "required": False, "nullable": True}
        ],
    }


def test_descriptor_round_trip_has_independently_specified_identity():
    schema = JsonlSchema((JsonlField(7, "x", "text", False, True),))
    assert schema.descriptor == descriptor()
    assert JsonlSchema.from_descriptor(descriptor()) == schema
    literal = b'{"fields":[{"id":7,"name":"x","nullable":true,"required":false,"type":"text"}],"format":"pipewhy.jsonl-schema","version":1}'
    assert schema.identity == sha256(literal).hexdigest()
    changed = schema.descriptor
    changed["fields"][0]["name"] = "different"
    assert schema.descriptor == descriptor()


@pytest.mark.parametrize(
    "change",
    [
        "extra",
        "missing",
        "version",
        "version_bool",
        "format",
        "fields_type",
        "field_extra",
        "field_missing",
        "id_bool",
        "required_int",
        "nullable_int",
        "wrong_name",
        "kind",
        "empty",
    ],
)
def test_invalid_or_changed_descriptors_are_rejected(change):
    value = deepcopy(descriptor())
    field = value["fields"][0]
    if change == "extra":
        value["extra"] = 1
    elif change == "missing":
        del value["format"]
    elif change == "version":
        value["version"] = 2
    elif change == "version_bool":
        value["version"] = True
    elif change == "format":
        value["format"] = "other"
    elif change == "fields_type":
        value["fields"] = {}
    elif change == "field_extra":
        field["extra"] = 1
    elif change == "field_missing":
        del field["id"]
    elif change == "id_bool":
        field["id"] = True
    elif change == "required_int":
        field["required"] = 0
    elif change == "nullable_int":
        field["nullable"] = 1
    elif change == "wrong_name":
        field["name"] = ""
    elif change == "kind":
        field["type"] = "nested"
    else:
        value["fields"] = []
    with pytest.raises(ValueError):
        JsonlSchema.from_descriptor(value)


@pytest.mark.parametrize(
    "value",
    [
        None,
        [],
        "schema",
        {1: "invalid"},
        {"format": "pipewhy.jsonl-schema", "version": 1, "fields": [None]},
    ],
)
def test_non_descriptor_objects_are_rejected(value):
    with pytest.raises(ValueError):
        JsonlSchema.from_descriptor(value)
