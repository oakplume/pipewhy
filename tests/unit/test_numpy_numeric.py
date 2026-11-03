from dataclasses import replace

import numpy as np
import pytest

from pipewhy.adapters.numpy import NumpyAdapter, NumpySource
from pipewhy.formats import (
    NumpyLimits,
    NumpySchema,
    numpy_source_version,
    read_numpy_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def rows(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize(
    "dtype,byte_order,values",
    [
        ("uint64", "little", [0, 2**64 - 1]),
        ("uint64", "big", [0, 2**64 - 1]),
        ("float64", "little", [-0.0, 3.5]),
        ("float64", "big", [-0.0, 3.5]),
        ("bool", "not-applicable", [True, False]),
    ],
)
@pytest.mark.parametrize("profile", list(Profile))
def test_real_numeric_dtype_values(dtype, byte_order, values, profile):
    code = {"uint64": "u8", "float64": "f8", "bool": "?"}[dtype]
    prefix = {"little": "<", "big": ">", "not-applicable": "|"}[byte_order]
    source = np.array(values, dtype=prefix + code)
    schema = NumpySchema((0,), byte_order, 1, dtype)
    limits = NumpyLimits(10, 2, 10000, 1, 1000)
    version = numpy_source_version(source, schema=schema, limits=limits)
    assert NumpySchema.from_descriptor(schema.descriptor) == schema
    assert NumpyAdapter(
        NumpySource("sample", source, schema, limits)
    ).capabilities().scalar_types == (dtype,)
    assert rows(
        read_numpy_batches(
            source, sha256_hex=version, schema=schema, limits=limits, profile=profile
        )
    ) == [tuple(encode_record([(0, value)], profile=profile).words) for value in values]


def test_float_nan_payloads_and_logical_equivalence():
    bits = np.array([0x7FF8000000000011, 0x7FF8000000000022], dtype=np.uint64)
    source = bits.view(np.float64)
    schema = NumpySchema((0,), "little", 1, "float64")
    limits = NumpyLimits(10, 2, 10000, 10, 1000)
    version = numpy_source_version(source, schema=schema, limits=limits)
    strict = rows(
        read_numpy_batches(source, sha256_hex=version, schema=schema, limits=limits)
    )
    logical = rows(
        read_numpy_batches(
            source,
            sha256_hex=version,
            schema=schema,
            limits=limits,
            profile=Profile.LOGICAL,
        )
    )
    assert strict[0] != strict[1]
    assert logical[0] == logical[1]


def test_dtype_and_byte_order_are_part_of_schema_identity():
    original = NumpySchema((0,), "little", 1)
    assert replace(original, dtype="float64").identity != original.identity
    with pytest.raises(ValueError, match="byte order"):
        NumpySchema((0,), "little", 1, "bool")
    with pytest.raises(ValueError, match="byte order"):
        NumpySchema((0,), "not-applicable", 1, "float64")
    with pytest.raises(ValueError, match="dtype"):
        NumpySchema((0,), "little", 1, "object")


def test_rejects_noncanonical_boolean_bytes():
    data = np.array([0, 2], dtype=np.uint8).view(np.bool_)
    schema = NumpySchema((0,), "not-applicable", 1, "bool")
    with pytest.raises(ValueError, match="NUMPY_VALUE_INVALID"):
        numpy_source_version(
            data, schema=schema, limits=NumpyLimits(10, 2, 10000, 10, 1000)
        )


def test_rejects_noncanonical_byte_in_strided_boolean_matrix():
    data = np.array([[0, 2], [1, 0]], dtype=np.uint8).view(np.bool_)[:, ::-1]
    schema = NumpySchema((0, 1), "not-applicable", 2, "bool")
    with pytest.raises(ValueError, match="NUMPY_VALUE_INVALID"):
        numpy_source_version(
            data, schema=schema, limits=NumpyLimits(10, 2, 10000, 10, 1000)
        )


def test_rejects_unqualified_dtype_metadata():
    data = np.array([1], dtype=np.dtype("int64", metadata={"unit": "private"}))
    with pytest.raises(ValueError, match="NUMPY_DTYPE_UNSUPPORTED"):
        numpy_source_version(
            data,
            schema=NumpySchema((0,), "little", 1),
            limits=NumpyLimits(10, 2, 10000, 10, 1000),
        )
