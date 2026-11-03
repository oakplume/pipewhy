from dataclasses import replace
from typing import cast

import numpy as np
import pytest

from pipewhy.formats import numpy_reader
from pipewhy.formats.numpy_reader import (
    NumpyReadError,
    numpy_source_version,
    read_numpy_batches,
)
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def records(batches):
    output = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        output.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return output


def limits():
    return NumpyLimits(10, 5, 4096, 1, 1000)


@pytest.mark.parametrize("dtype,order", [("<i8", "little"), (">i8", "big")])
@pytest.mark.parametrize("profile", list(Profile))
def test_matrix_byte_order_and_noncontiguous_view(dtype, order, profile):
    source = np.array([[1, 2, 3], [4, 5, 6]], dtype=dtype)[:, ::-1]
    schema = NumpySchema((8, 9, 10), order, 2)
    version = numpy_source_version(source, schema=schema, limits=limits())
    batches = read_numpy_batches(
        source, sha256_hex=version, schema=schema, limits=limits(), profile=profile
    )
    assert records(batches) == [
        tuple(encode_record([(8, 3), (9, 2), (10, 1)], profile=profile).words),
        tuple(encode_record([(8, 6), (9, 5), (10, 4)], profile=profile).words),
    ]
    assert len(batches) == 2


def test_vector_empty_and_changed_source():
    source = np.array([1, -5], dtype="<i8")
    schema = NumpySchema((2,), "little", 1)
    version = numpy_source_version(source, schema=schema, limits=limits())
    assert (
        len(
            records(
                read_numpy_batches(
                    source, sha256_hex=version, schema=schema, limits=limits()
                )
            )
        )
        == 2
    )
    source[0] = 9
    with pytest.raises(NumpyReadError, match="NUMPY_SOURCE_VERSION_MISMATCH"):
        read_numpy_batches(source, sha256_hex=version, schema=schema, limits=limits())
    empty = np.array([], dtype="<i8")
    version = numpy_source_version(empty, schema=schema, limits=limits())
    assert (
        read_numpy_batches(empty, sha256_hex=version, schema=schema, limits=limits())
        == ()
    )


@pytest.mark.parametrize(
    "source",
    [
        np.array([1], dtype=object),
        np.array([1.0]),
        np.array([(1,)], dtype=[("a", "i8")]),
        np.ma.array([1], mask=[True]),
    ],
)
def test_unsupported_array_or_dtype_fails_closed(source):
    schema = NumpySchema((0,), "little", 1)
    with pytest.raises((TypeError, NumpyReadError)):
        numpy_source_version(source, schema=schema, limits=limits())


def test_schema_and_resource_limits():
    source = np.array([[1, 2], [3, 4]], dtype="<i8")
    schema = NumpySchema((1, 2), "little", 2)
    for other in [
        replace(schema, dimensions=1, field_ids=(1,)),
        replace(schema, field_ids=(1,)),
    ]:
        with pytest.raises(NumpyReadError, match="SCHEMA_MISMATCH"):
            numpy_source_version(source, schema=other, limits=limits())
    for other, reason in [
        (replace(limits(), rows=1), "SOURCE_LIMIT"),
        (replace(limits(), columns=1), "SOURCE_LIMIT"),
        (replace(limits(), staged_bytes=1), "STAGING_LIMIT"),
        (replace(limits(), batch_words=1), "RECORD_WORD_LIMIT"),
    ]:
        with pytest.raises(NumpyReadError, match=reason):
            numpy_source_version(source, schema=schema, limits=other)


def test_mutation_between_observations(monkeypatch):
    source = np.array([1], dtype="<i8")
    schema = NumpySchema((0,), "little", 1)
    original = numpy_reader._observe
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            source[0] = 2
        return result

    monkeypatch.setattr(numpy_reader, "_observe", mutate)
    with pytest.raises(NumpyReadError, match="NUMPY_SOURCE_CHANGED"):
        numpy_source_version(source, schema=schema, limits=limits())


def test_invalid_contract_and_version():
    source = np.array([1], dtype="<i8")
    schema = NumpySchema((0,), "little", 1)
    with pytest.raises(TypeError):
        numpy_source_version(
            source, schema=cast(NumpySchema, object()), limits=limits()
        )
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        read_numpy_batches(source, sha256_hex="BAD", schema=schema, limits=limits())


def test_read_detects_change_between_observations(monkeypatch):
    source = np.array([1], dtype="<i8")
    schema = NumpySchema((0,), "little", 1)
    version = numpy_source_version(source, schema=schema, limits=limits())
    original = numpy_reader._observe
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            source[0] = 7
        return result

    monkeypatch.setattr(numpy_reader, "_observe", mutate)
    with pytest.raises(NumpyReadError, match="NUMPY_SOURCE_CHANGED"):
        read_numpy_batches(source, sha256_hex=version, schema=schema, limits=limits())


def test_missing_optional_dependency(monkeypatch):
    import builtins

    original = builtins.__import__

    def missing(name, *args, **kwargs):
        if name == "numpy":
            raise ImportError("unavailable")
        return original(name, *args, **kwargs)

    source = np.array([1], dtype="<i8")
    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(NumpyReadError, match="NUMPY_CAPABILITY_UNAVAILABLE"):
        numpy_source_version(
            source, schema=NumpySchema((0,), "little", 1), limits=limits()
        )


def test_reader_requires_schema_and_limits():
    source = np.array([1], dtype="<i8")
    with pytest.raises(TypeError):
        read_numpy_batches(
            source,
            sha256_hex="0" * 64,
            schema=NumpySchema((0,), "little", 1),
            limits=cast(NumpyLimits, object()),
        )
