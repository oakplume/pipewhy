from hashlib import sha256
import json

import pytest

from pipewhy.formats import CsvField, CsvSchema


def test_descriptor_roundtrip_and_independent_identity():
    schema = CsvSchema((CsvField(0, "x", "text"),))
    expected = {
        "format": "pipewhy.csv-schema",
        "version": 1,
        "encoding": "utf-8",
        "fields": [
            {
                "id": 0,
                "name": "x",
                "type": "text",
                "nullable": False,
                "null_markers": [],
            }
        ],
    }
    wire = b'{"encoding":"utf-8","fields":[{"id":0,"name":"x","null_markers":[],"nullable":false,"type":"text"}],"format":"pipewhy.csv-schema","version":1}'
    assert schema.descriptor == expected
    assert schema.identity == sha256(wire).hexdigest()
    assert CsvSchema.from_descriptor(expected) == schema
    descriptor = schema.descriptor
    descriptor["fields"][0]["name"] = "changed"
    assert schema.descriptor["fields"][0]["name"] == "x"
    assert schema.identity == sha256(wire).hexdigest()


def test_descriptor_preserves_field_order_types_and_nulls():
    schema = CsvSchema(
        (
            CsvField(8, "café", "decimal", True, ("", "NULL")),
            CsvField(1, "count", "uint64"),
        ),
        encoding="utf-8-sig",
    )
    restored = CsvSchema.from_descriptor(schema.descriptor)
    assert restored == schema
    assert restored.identity == schema.identity
    assert restored.fields[0].null_markers == ("", "NULL")


@pytest.mark.parametrize(
    "mutation",
    [
        "extra_top_level",
        "missing_top_level",
        "wrong_format",
        "boolean_version",
        "unsupported_version",
        "invalid_encoding",
        "non_list_fields",
        "empty_fields",
        "non_object_field",
        "extra_field_key",
        "missing_field_key",
        "non_list_markers",
        "invalid_marker_value",
        "invalid_field_id",
        "invalid_type",
        "invalid_nullable",
        "duplicate_names",
        "duplicate_ids",
    ],
)
def test_descriptor_rejects_ambiguous_or_invalid_input(mutation):
    schema = CsvSchema((CsvField(0, "x", "text"),))
    document = json.loads(json.dumps(schema.descriptor))
    field = document["fields"][0]
    if mutation == "extra_top_level":
        document["extra"] = 1
    elif mutation == "missing_top_level":
        del document["encoding"]
    elif mutation == "wrong_format":
        document["format"] = "other"
    elif mutation == "boolean_version":
        document["version"] = True
    elif mutation == "unsupported_version":
        document["version"] = 2
    elif mutation == "invalid_encoding":
        document["encoding"] = "latin-1"
    elif mutation == "non_list_fields":
        document["fields"] = ()
    elif mutation == "empty_fields":
        document["fields"] = []
    elif mutation == "non_object_field":
        document["fields"] = ["x"]
    elif mutation == "extra_field_key":
        field["extra"] = 1
    elif mutation == "missing_field_key":
        del field["name"]
    elif mutation == "non_list_markers":
        field["null_markers"] = ("NULL",)
    elif mutation == "invalid_marker_value":
        field["null_markers"] = [None]
    elif mutation == "invalid_field_id":
        field["id"] = True
    elif mutation == "invalid_type":
        field["type"] = "unknown"
    elif mutation == "invalid_nullable":
        field["nullable"] = 1
    elif mutation == "duplicate_names":
        document["fields"].append({**field, "id": 1})
    elif mutation == "duplicate_ids":
        document["fields"].append({**field, "name": "y"})
    with pytest.raises(ValueError):
        CsvSchema.from_descriptor(document)


@pytest.mark.parametrize("value", [None, [], "{}"])
def test_descriptor_requires_an_object(value):
    with pytest.raises(ValueError, match="descriptor"):
        CsvSchema.from_descriptor(value)
