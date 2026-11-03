from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from pipewhy.formats import (
    PandasField,
    PandasLimits,
    PandasSchema,
    pandas_source_version,
    read_pandas_batches,
)
from pipewhy.formats.pandas_reader import PandasReadError
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def rows(batches):
    output = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        output.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return output


@pytest.mark.parametrize(
    "dtype,values,expected",
    [
        ("uint64", np.array([0, 2**64 - 1], dtype="uint64"), [0, 2**64 - 1]),
        ("UInt64", pd.array([2**64 - 1, pd.NA], dtype="UInt64"), [2**64 - 1, None]),
        ("float64", np.array([-0.0, 3.5], dtype="float64"), [-0.0, 3.5]),
        ("Float64", pd.array([3.5, pd.NA], dtype="Float64"), [3.5, None]),
        ("bool", np.array([True, False], dtype="bool"), [True, False]),
        ("boolean", pd.array([True, pd.NA], dtype="boolean"), [True, None]),
    ],
)
@pytest.mark.parametrize("profile", list(Profile))
def test_numeric_types_preserve_values_and_missing(dtype, values, expected, profile):
    source = pd.DataFrame({"value": values})
    nullable = dtype in ("UInt64", "Float64", "boolean")
    schema = PandasSchema((PandasField(4, "value", dtype, nullable),))
    limits = PandasLimits(10, 2, 100, 10000, 1, 1000)
    version = pandas_source_version(source, schema=schema, limits=limits)
    actual = read_pandas_batches(
        source, sha256_hex=version, schema=schema, limits=limits, profile=profile
    )
    assert rows(actual) == [
        tuple(encode_record([(4, value)], profile=profile).words) for value in expected
    ]
    if nullable:
        with pytest.raises(PandasReadError, match="NULL_NOT_ALLOWED"):
            pandas_source_version(
                source,
                schema=PandasSchema((replace(schema.fields[0], nullable=False),)),
                limits=limits,
            )


def test_float_nan_payload_and_missing_remain_distinct():
    bits = np.array([0x7FF8000000000011, 0x7FF8000000000022], dtype=np.uint64)
    values = bits.view(np.float64)
    first = pd.DataFrame(
        {"value": pd.arrays.FloatingArray(values, np.array([False, True]))}
    )
    schema = PandasSchema((PandasField(0, "value", "Float64", True),))
    limits = PandasLimits(10, 2, 100, 10000, 10, 1000)
    version = pandas_source_version(first, schema=schema, limits=limits)
    strict = rows(
        read_pandas_batches(first, sha256_hex=version, schema=schema, limits=limits)
    )
    assert strict == [
        tuple(encode_record([(0, float(values[0]))]).words),
        tuple(encode_record([(0, None)]).words),
    ]
    changed = pd.DataFrame(
        {"value": pd.arrays.FloatingArray(values[::-1].copy(), np.array([False, True]))}
    )
    changed_version = pandas_source_version(changed, schema=schema, limits=limits)
    assert version != changed_version
    logical1 = rows(
        read_pandas_batches(
            first,
            sha256_hex=version,
            schema=schema,
            limits=limits,
            profile=Profile.LOGICAL,
        )
    )
    logical2 = rows(
        read_pandas_batches(
            changed,
            sha256_hex=changed_version,
            schema=schema,
            limits=limits,
            profile=Profile.LOGICAL,
        )
    )
    assert logical1 == logical2


@pytest.mark.parametrize("dtype", ["int64", "uint64", "float64", "bool"])
def test_native_numpy_backed_dtype_cannot_declare_missing(dtype):
    with pytest.raises(ValueError, match="null policy"):
        PandasField(0, "value", dtype, True)


def test_adapter_reports_scalar_capabilities():
    from pipewhy.adapters.pandas import PandasAdapter, PandasSource

    source = pd.DataFrame(
        {
            "a": np.array([1], dtype="uint64"),
            "b": np.array([1.5], dtype="float64"),
            "c": np.array([True], dtype="bool"),
        }
    )
    schema = PandasSchema(
        (
            PandasField(0, "a", "uint64"),
            PandasField(1, "b", "float64"),
            PandasField(2, "c", "bool"),
        )
    )
    limits = PandasLimits(10, 3, 100, 10000, 10, 1000)
    assert PandasAdapter(
        PandasSource("source", source, schema, limits)
    ).capabilities().scalar_types == ("uint64", "float64", "bool")


@pytest.mark.parametrize("extension", [False, True])
def test_rejects_noncanonical_boolean_storage(extension):
    raw = np.array([2, 0], dtype=np.uint8).view(np.bool_)
    values = pd.arrays.BooleanArray(raw, np.array([False, True])) if extension else raw
    dtype = "boolean" if extension else "bool"
    schema = PandasSchema((PandasField(0, "value", dtype, extension),))
    source = pd.DataFrame({"value": values})
    with pytest.raises(PandasReadError, match="PANDAS_VALUE_INVALID"):
        pandas_source_version(
            source, schema=schema, limits=PandasLimits(10, 2, 100, 10000, 2, 1000)
        )


def test_boolean_conversion_buffer_respects_staging_budget():
    source = pd.DataFrame({"value": pd.array([True, pd.NA], dtype="boolean")})
    schema = PandasSchema((PandasField(0, "value", "boolean", True),))
    with pytest.raises(PandasReadError, match="PANDAS_STAGING_LIMIT"):
        pandas_source_version(
            source, schema=schema, limits=PandasLimits(10, 2, 100, 1, 2, 1000)
        )


def test_rejects_unqualified_numpy_dtype_metadata():
    values = np.array([1], dtype=np.dtype("int64", metadata={"unit": "private"}))
    source = pd.DataFrame({"value": values})
    schema = PandasSchema((PandasField(0, "value", "int64"),))
    with pytest.raises(PandasReadError, match="PANDAS_DTYPE_UNSUPPORTED"):
        pandas_source_version(
            source, schema=schema, limits=PandasLimits(10, 2, 100, 10000, 2, 1000)
        )
