from dataclasses import replace
import json
from typing import cast

import pandas as pd
import pytest

from pipewhy.adapters.pandas import PandasSeriesAdapter, PandasSeriesSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    PandasField,
    PandasLimits,
    PandasSchema,
    PandasSeriesSchema,
    pandas_series_source_version,
    read_pandas_series_batches,
)
from pipewhy.formats import pandas_reader
from pipewhy.formats.pandas_reader import PandasReadError
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def configured():
    series = pd.Series(
        pd.array([1, pd.NA, 3], dtype="Int64"), name="amount", index=[10, 20, 30]
    )
    schema = PandasSeriesSchema(PandasField(1, "amount", "Int64", True))
    return series, schema, PandasLimits(10, 2, 100, 10000, 2, 1000)


def test_schema_roundtrip_and_distinct_frame_identity():
    _, schema, _ = configured()
    assert PandasSeriesSchema.from_descriptor(schema.descriptor) == schema
    assert schema.identity != PandasSchema(schema.fields).identity
    descriptor = schema.descriptor
    descriptor["fields"] = [
        descriptor["fields"][0],
        {"id": 2, "name": "second", "dtype": "int64", "nullable": False},
    ]
    with pytest.raises(ValueError, match="exactly one"):
        PandasSeriesSchema.from_descriptor(descriptor)
    with pytest.raises(ValueError):
        replace(schema, index_policy="include")
    with pytest.raises(ValueError):
        PandasSeriesSchema(cast(PandasField, object()))
    for value in (
        None,
        {},
        {**schema.descriptor, "fields": []},
        {**schema.descriptor, "extra": 1},
    ):
        with pytest.raises(ValueError):
            PandasSeriesSchema.from_descriptor(value)


@pytest.mark.parametrize("profile", list(Profile))
def test_capture_series_reopens_after_mutation(tmp_path, profile):
    series, schema, limits = configured()
    source = PandasSeriesSource("orders", series, schema, limits)
    assert source.kind == "pandas-series"
    version = pandas_series_source_version(series, schema=schema, limits=limits)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(source, store, version, profile=profile, retain="value")
    series.iloc[0] = 99
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    context = FingerprintContext(schema.identity, profile.identity, Mode.MULTISET)
    expected = fingerprint(
        [encode_record([(1, value)], profile=profile) for value in (1, None, 3)],
        context,
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert snapshot.metadata.coverage == "COMPLETE"
    assert bundle.retained(1) is not None
    assert (
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["pandas_series_schema"]
        == schema.descriptor
    )
    assert (
        PandasSeriesAdapter(source).discover().namespace
        == "pipewhy.pandas-series.v1:orders"
    )
    assert PandasSeriesAdapter(source).lineage().failures
    assert PandasSeriesAdapter(source).capabilities().scalar_types == ("int64",)


def test_index_exclusion_stale_version_and_name_mismatch(tmp_path):
    series, schema, limits = configured()
    version = pandas_series_source_version(series, schema=schema, limits=limits)
    series.index = [3, 2, 1]
    assert pandas_series_source_version(series, schema=schema, limits=limits) == version
    series.iloc[0] = 7
    with pytest.raises(PandasReadError, match="VERSION_MISMATCH"):
        read_pandas_series_batches(
            series, sha256_hex=version, schema=schema, limits=limits
        )
    snapshot = scan_source(
        PandasSeriesSource("orders", series, schema, limits),
        LocalSnapshotStore(tmp_path / "store"),
        version,
        retain="value",
    )
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert not snapshot.arrays["record_words"]
    assert load_capture(snapshot).retained(1) is None
    series.name = "other"
    with pytest.raises(PandasReadError, match="SCHEMA_MISMATCH"):
        pandas_series_source_version(series, schema=schema, limits=limits)


def test_detects_change_between_observations(monkeypatch):
    series, schema, limits = configured()
    version = pandas_series_source_version(series, schema=schema, limits=limits)
    original = pandas_reader._observe_series
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            series.iloc[0] = 5
        return result

    monkeypatch.setattr(pandas_reader, "_observe_series", mutate)
    with pytest.raises(PandasReadError, match="SOURCE_CHANGED"):
        read_pandas_series_batches(
            series, sha256_hex=version, schema=schema, limits=limits
        )


def test_invalid_series_contract():
    series, schema, limits = configured()
    with pytest.raises(TypeError):
        pandas_series_source_version(
            cast(pd.Series, object()), schema=schema, limits=limits
        )
    with pytest.raises(TypeError):
        pandas_series_source_version(
            series, schema=cast(PandasSeriesSchema, object()), limits=limits
        )
    with pytest.raises(TypeError):
        read_pandas_series_batches(
            series,
            sha256_hex="0" * 64,
            schema=schema,
            limits=cast(PandasLimits, object()),
        )
    with pytest.raises(ValueError):
        read_pandas_series_batches(
            series, sha256_hex="BAD", schema=schema, limits=limits
        )
    with pytest.raises(ValueError):
        PandasSeriesAdapter(cast(PandasSeriesSource, object()))
    with pytest.raises(ValueError):
        PandasSeriesSource("../bad", series, schema, limits)
    with pytest.raises(ValueError):
        PandasSeriesSource("source", series, cast(PandasSeriesSchema, object()), limits)


def test_series_version_detects_change_between_observations(monkeypatch):
    series, schema, limits = configured()
    original = pandas_reader._observe_series
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            series.iloc[0] = 5
        return result

    monkeypatch.setattr(pandas_reader, "_observe_series", mutate)
    with pytest.raises(PandasReadError, match="SOURCE_CHANGED"):
        pandas_series_source_version(series, schema=schema, limits=limits)


def test_series_optional_dependency_missing(monkeypatch):
    import builtins

    series, schema, limits = configured()
    original = builtins.__import__

    def missing(name, *args, **kwargs):
        if name == "pandas":
            raise ImportError("unavailable")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(PandasReadError, match="CAPABILITY_UNAVAILABLE"):
        pandas_series_source_version(series, schema=schema, limits=limits)
