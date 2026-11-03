from dataclasses import replace
from typing import cast

import pytest

from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.model.tables import NULL_ID


def test_schema_roundtrip_and_byte_order_identity():
    schema = NumpySchema((1, 2), "little", 2)
    assert NumpySchema.from_descriptor(schema.descriptor) == schema
    assert replace(schema, byte_order="big").identity != schema.identity
    assert replace(schema, field_ids=(2, 1)).identity != schema.identity


@pytest.mark.parametrize(
    "fields,order,dimensions",
    [
        ((), "little", 1),
        ((1, 1), "big", 2),
        ((NULL_ID,), "little", 1),
        ((True,), "little", 1),
        ((1,), "native", 1),
        ((1,), "little", 3),
        ((1, 2), "little", 1),
    ],
)
def test_schema_rejects_ambiguous_or_invalid_fields(fields, order, dimensions):
    with pytest.raises(ValueError):
        NumpySchema(fields, order, dimensions)


@pytest.mark.parametrize(
    "descriptor",
    [
        None,
        {},
        {
            "format": "pipewhy.numpy-schema",
            "version": True,
            "field_ids": [1],
            "byte_order": "little",
            "dimensions": 1,
            "dtype": "int64",
        },
        {
            "format": "pipewhy.numpy-schema",
            "version": 1,
            "field_ids": [1],
            "byte_order": "little",
            "dimensions": 1,
            "dtype": "object",
        },
    ],
)
def test_descriptor_rejects_invalid_input(descriptor):
    with pytest.raises(ValueError):
        NumpySchema.from_descriptor(descriptor)


@pytest.mark.parametrize("value", [0, -1, True, 2**63])
def test_limits_reject_invalid_values(value):
    with pytest.raises(ValueError):
        NumpyLimits(cast(int, value), 1, 1, 1, 1)
