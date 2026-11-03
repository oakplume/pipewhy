from copy import deepcopy
from hashlib import sha256

import pytest

from pipewhy.formats import JsonDocumentSchema, JsonField


def descriptor():
    return {
        "format": "pipewhy.json-document-schema",
        "version": 1,
        "framing": "array",
        "fields": [
            {"id": 7, "name": "x", "type": "text", "required": False, "nullable": True}
        ],
    }


def test_descriptor_round_trip_and_identity_match_independent_literal():
    schema = JsonDocumentSchema((JsonField(7, "x", "text", False, True),), "array")
    assert schema.descriptor == descriptor()
    assert JsonDocumentSchema.from_descriptor(descriptor()) == schema
    literal = b'{"fields":[{"id":7,"name":"x","nullable":true,"required":false,"type":"text"}],"format":"pipewhy.json-document-schema","framing":"array","version":1}'
    assert schema.identity == sha256(literal).hexdigest()
    changed = schema.descriptor
    changed["framing"] = "object"
    assert schema.descriptor == descriptor()


@pytest.mark.parametrize(
    "change",
    [
        "extra",
        "missing",
        "version",
        "version_bool",
        "format",
        "framing",
        "fields_type",
        "field_extra",
        "id_bool",
        "nullable_int",
        "kind",
        "empty",
    ],
)
def test_descriptor_rejects_unknown_or_invalid_values(change):
    value = deepcopy(descriptor())
    field = value["fields"][0]
    if change == "extra":
        value["extra"] = 1
    elif change == "missing":
        del value["framing"]
    elif change == "version":
        value["version"] = 2
    elif change == "version_bool":
        value["version"] = True
    elif change == "format":
        value["format"] = "pipewhy.jsonl-schema"
    elif change == "framing":
        value["framing"] = "auto"
    elif change == "fields_type":
        value["fields"] = {}
    elif change == "field_extra":
        field["extra"] = 1
    elif change == "id_bool":
        field["id"] = True
    elif change == "nullable_int":
        field["nullable"] = 1
    elif change == "kind":
        field["type"] = "nested"
    else:
        value["fields"] = []
    with pytest.raises(ValueError):
        JsonDocumentSchema.from_descriptor(value)


@pytest.mark.parametrize("value", [None, [], "schema", {1: "invalid"}])
def test_non_descriptor_objects_fail(value):
    with pytest.raises(ValueError):
        JsonDocumentSchema.from_descriptor(value)
