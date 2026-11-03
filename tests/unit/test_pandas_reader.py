from dataclasses import replace
from typing import cast

import numpy as np
import pandas as pd
import pytest

from pipewhy.formats import pandas_reader
from pipewhy.formats.pandas_reader import (
    PandasReadError,
    pandas_source_version,
    read_pandas_batches,
)
from pipewhy.formats.pandas_schema import PandasField, PandasLimits, PandasSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    return PandasSchema(
        (
            PandasField(1, "id", "Int64", True),
            PandasField(2, "name", "string-python", True),
        )
    )


def limits():
    return PandasLimits(10, 4, 128, 4096, 1, 1000)


def frame():
    return pd.DataFrame(
        {
            "id": pd.array([1, pd.NA, -3], dtype="Int64"),
            "name": pd.array(
                ["café", "e\u0301", pd.NA],
                dtype=pd.StringDtype(storage="python", na_value=pd.NA),
            ),
        }
    )


def rows(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_verified_read_preserves_nullable_values_and_order(profile):
    data = frame()
    version = pandas_source_version(data, schema=schema(), limits=limits())
    actual = read_pandas_batches(
        data, sha256_hex=version, schema=schema(), limits=limits(), profile=profile
    )
    expected = [
        [(1, 1), (2, "café")],
        [(1, None), (2, "e\u0301")],
        [(1, -3), (2, None)],
    ]
    assert rows(actual) == [
        tuple(encode_record(row, profile=profile).words) for row in expected
    ]
    assert len(actual) == 3


def test_source_identity_excludes_index_and_detects_changed_values():
    data = frame()
    version = pandas_source_version(data, schema=schema(), limits=limits())
    data.index = pd.Index([10, 20, 30])
    assert pandas_source_version(data, schema=schema(), limits=limits()) == version
    data.loc[10, "id"] = 5
    with pytest.raises(PandasReadError, match="PANDAS_SOURCE_VERSION_MISMATCH"):
        read_pandas_batches(data, sha256_hex=version, schema=schema(), limits=limits())


def test_noncontiguous_selection_and_empty_frame():
    data = frame().iloc[::2]
    version = pandas_source_version(data, schema=schema(), limits=limits())
    assert (
        len(
            rows(
                read_pandas_batches(
                    data, sha256_hex=version, schema=schema(), limits=limits()
                )
            )
        )
        == 2
    )
    empty = frame().iloc[:0]
    version = pandas_source_version(empty, schema=schema(), limits=limits())
    assert (
        read_pandas_batches(empty, sha256_hex=version, schema=schema(), limits=limits())
        == ()
    )


@pytest.mark.parametrize(
    "change,reason",
    [
        (lambda f: f.set_axis(["id", "id"], axis=1), "PANDAS_INVALID_COLUMNS"),
        (lambda f: f[["name", "id"]], "PANDAS_SCHEMA_MISMATCH"),
        (lambda f: f.assign(id=f["id"].astype("float64")), "PANDAS_DTYPE_UNSUPPORTED"),
        (
            lambda f: f.assign(name=f["name"].astype("object")),
            "PANDAS_DTYPE_UNSUPPORTED",
        ),
    ],
)
def test_ambiguous_columns_and_unsupported_dtypes_are_rejected(change, reason):
    with pytest.raises(PandasReadError, match=reason):
        pandas_source_version(change(frame()), schema=schema(), limits=limits())


def test_exact_int64_dtype_does_not_coerce_large_values():
    value = 9007199254740993
    data = pd.DataFrame({"id": np.array([value], dtype="int64")})
    selected = PandasSchema((PandasField(7, "id", "int64"),))
    version = pandas_source_version(data, schema=selected, limits=limits())
    actual = read_pandas_batches(
        data, sha256_hex=version, schema=selected, limits=limits()
    )
    assert rows(actual) == [tuple(encode_record([(7, value)]).words)]


def test_null_field_record_and_staging_limits():
    data = frame()
    required = PandasSchema(
        (PandasField(1, "id", "Int64"), PandasField(2, "name", "string-python", True))
    )
    with pytest.raises(PandasReadError, match="PANDAS_NULL_NOT_ALLOWED"):
        pandas_source_version(data, schema=required, limits=limits())
    for bound, reason in [
        (replace(limits(), rows=2), "PANDAS_SOURCE_LIMIT"),
        (replace(limits(), columns=1), "PANDAS_SOURCE_LIMIT"),
        (replace(limits(), field_bytes=2), "PANDAS_FIELD_LIMIT"),
        (replace(limits(), staged_bytes=8), "PANDAS_STAGING_LIMIT"),
        (replace(limits(), batch_words=1), "PANDAS_RECORD_WORD_LIMIT"),
    ]:
        with pytest.raises(PandasReadError, match=reason):
            pandas_source_version(data, schema=schema(), limits=bound)


def test_detects_changes_between_stage_and_verification(monkeypatch):
    data = frame()
    version = pandas_source_version(data, schema=schema(), limits=limits())
    original = pandas_reader._observe

    def change(*args, **kwargs):
        result = original(*args, **kwargs)
        if kwargs["retain"]:
            data.loc[0, "id"] = 2
        return result

    monkeypatch.setattr(pandas_reader, "_observe", change)
    with pytest.raises(PandasReadError, match="PANDAS_SOURCE_CHANGED"):
        read_pandas_batches(data, sha256_hex=version, schema=schema(), limits=limits())


def test_invalid_configuration_and_version_are_rejected():
    data = frame()
    with pytest.raises(TypeError):
        pandas_source_version(data, schema=cast(PandasSchema, None), limits=limits())
    with pytest.raises(TypeError):
        pandas_source_version(cast(pd.DataFrame, {}), schema=schema(), limits=limits())
    with pytest.raises(ValueError):
        read_pandas_batches(data, sha256_hex="BAD", schema=schema(), limits=limits())


def test_unavailable_dependency_and_invalid_unicode_are_sanitized(monkeypatch):
    import builtins

    data = frame()
    original = builtins.__import__

    def blocked(name, *args, **kwargs):
        if name == "pandas":
            raise ImportError("missing")
        return original(name, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(builtins, "__import__", blocked)
        with pytest.raises(PandasReadError, match="PANDAS_CAPABILITY_UNAVAILABLE"):
            pandas_source_version(data, schema=schema(), limits=limits())
    data.loc[0, "name"] = "\ud800"
    with pytest.raises(PandasReadError, match="PANDAS_VALUE_INVALID"):
        pandas_source_version(data, schema=schema(), limits=limits())


def test_corrupted_array_and_interrupted_iteration_fail_closed(monkeypatch):
    data = frame()
    integer_array = type(data["id"].array)
    with monkeypatch.context() as patch:
        patch.setattr(integer_array, "__getitem__", lambda self, key: "wrong")
        with pytest.raises(PandasReadError, match="PANDAS_VALUE_INVALID"):
            pandas_source_version(data, schema=schema(), limits=limits())
    with monkeypatch.context() as patch:
        patch.setattr(
            integer_array,
            "__getitem__",
            lambda self, key: (_ for _ in ()).throw(IndexError("changed")),
        )
        with pytest.raises(PandasReadError, match="PANDAS_SOURCE_CHANGED"):
            pandas_source_version(data, schema=schema(), limits=limits())


def test_source_version_checks_both_observations(monkeypatch):
    data = frame()
    original = pandas_reader._observe
    calls = []

    def observed(*args, **kwargs):
        value = original(*args, **kwargs)
        calls.append(1)
        if len(calls) == 1:
            data.loc[0, "id"] = 2
        return value

    monkeypatch.setattr(pandas_reader, "_observe", observed)
    with pytest.raises(PandasReadError, match="PANDAS_SOURCE_CHANGED"):
        pandas_source_version(data, schema=schema(), limits=limits())


def test_read_rejects_wrong_schema_or_limits():
    data = frame()
    with pytest.raises(TypeError):
        read_pandas_batches(
            data, sha256_hex="0" * 64, schema=cast(PandasSchema, None), limits=limits()
        )
