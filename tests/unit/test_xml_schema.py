from dataclasses import replace

import pytest

from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlName, XmlSchema
from pipewhy.model.tables import NULL_ID


def schema():
    return XmlSchema(
        XmlName("urn:orders", "orders"),
        XmlName("urn:orders", "order"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:orders", "name"), "element", "text", False),
        ),
    )


def test_expanded_names_and_schema_identity_are_stable():
    original = schema()
    assert original.record.expanded == "urn:orders|order"
    assert original.fields[0].name.expanded == "id"
    assert XmlSchema.from_descriptor(original.descriptor) == original
    assert XmlSchema.from_descriptor(original.descriptor).identity == original.identity
    changed = replace(
        original,
        fields=(replace(original.fields[0], required=False), original.fields[1]),
    )
    assert changed.identity != original.identity
    descriptor = original.descriptor
    descriptor["root"]["namespace"] = "other"
    assert original.root.namespace == "urn:orders"


@pytest.mark.parametrize(
    "namespace,local",
    [
        (None, "x"),
        ("a|b", "x"),
        ("", ""),
        ("", ":x"),
        ("", "2abc"),
        ("", "a b"),
        ("", None),
        ("\ud800", "x"),
    ],
)
def test_names_reject_ambiguous_and_unsupported_values(namespace, local):
    with pytest.raises((ValueError, UnicodeEncodeError)):
        XmlName(namespace, local)


@pytest.mark.parametrize("field_id", [True, -1, NULL_ID, 1.2, "1"])
def test_field_rejects_invalid_ids(field_id):
    with pytest.raises(ValueError):
        XmlField(field_id, XmlName("", "x"), "element", "text")


@pytest.mark.parametrize(
    "name,location,kind,required",
    [
        (None, "element", "text", True),
        (XmlName("", "x"), "child", "text", True),
        (XmlName("", "x"), "element", "float", True),
        (XmlName("", "x"), "element", "text", 1),
    ],
)
def test_field_requires_supported_semantics(name, location, kind, required):
    with pytest.raises(ValueError):
        XmlField(1, name, location, kind, required)


@pytest.mark.parametrize(
    "change",
    [
        (),
        [],
        (1,),
        (
            XmlField(1, XmlName("", "x"), "element", "text"),
            XmlField(1, XmlName("", "y"), "element", "text"),
        ),
        (
            XmlField(1, XmlName("", "x"), "element", "text"),
            XmlField(2, XmlName("", "x"), "element", "text"),
        ),
    ],
)
def test_schema_rejects_invalid_or_ambiguous_fields(change):
    with pytest.raises(ValueError):
        replace(schema(), fields=change)


@pytest.mark.parametrize(
    "document",
    [
        None,
        [],
        {1: 2},
        {},
        {
            "format": "pipewhy.xml-schema",
            "version": True,
            "root": {},
            "record": {},
            "fields": [],
        },
        {
            "format": "pipewhy.xml-schema",
            "version": 1,
            "root": {},
            "record": {},
            "fields": [None],
        },
        {
            "format": "pipewhy.xml-schema",
            "version": 1,
            "root": {},
            "record": {},
            "fields": [{}],
        },
    ],
)
def test_schema_rejects_malformed_descriptors(document):
    with pytest.raises(ValueError):
        XmlSchema.from_descriptor(document)


@pytest.mark.parametrize("position", range(9))
@pytest.mark.parametrize("invalid", [True, 0, -1, 2**63, "1", None])
def test_each_resource_limit_must_be_a_positive_integer(position, invalid):
    values = [1] * 9
    values[position] = invalid
    with pytest.raises(ValueError):
        XmlLimits(*values)


def test_limits_allow_largest_signed_value():
    assert XmlLimits(*([2**63 - 1] * 9)).source_bytes == 2**63 - 1
