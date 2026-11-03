from dataclasses import replace
from typing import cast

import polars as pl
import pytest

from pipewhy.formats import polars_reader
from pipewhy.formats.polars_reader import (
    PolarsReadError,
    polars_source_version,
    read_polars_batches,
)
from pipewhy.formats.polars_schema import PolarsField, PolarsLimits, PolarsSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    return PolarsSchema(
        (PolarsField(1, "id", "int64", True), PolarsField(2, "name", "string", True))
    )


def limits():
    return PolarsLimits(10, 4, 128, 4096, 1, 1000)


def frame():
    return pl.DataFrame(
        {
            "id": pl.Series([1, None, -3], dtype=pl.Int64),
            "name": pl.Series(["café", "e\u0301", None], dtype=pl.String),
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
def test_verified_nullable_rows(profile):
    source = frame()
    version = polars_source_version(source, schema=schema(), limits=limits())
    actual = read_polars_batches(
        source, sha256_hex=version, schema=schema(), limits=limits(), profile=profile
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


def test_changed_and_empty_data():
    source = frame()
    version = polars_source_version(source, schema=schema(), limits=limits())
    source.replace_column(0, pl.Series("id", [4, None, -3], dtype=pl.Int64))
    with pytest.raises(PolarsReadError, match="POLARS_SOURCE_VERSION_MISMATCH"):
        read_polars_batches(
            source, sha256_hex=version, schema=schema(), limits=limits()
        )
    empty = source.clear()
    version = polars_source_version(empty, schema=schema(), limits=limits())
    assert (
        read_polars_batches(empty, sha256_hex=version, schema=schema(), limits=limits())
        == ()
    )


def test_schema_types_nulls_and_limits():
    source = frame()
    with pytest.raises(PolarsReadError, match="SCHEMA_MISMATCH"):
        polars_source_version(
            source.select("name", "id"), schema=schema(), limits=limits()
        )
    with pytest.raises(PolarsReadError, match="DTYPE_UNSUPPORTED"):
        polars_source_version(
            source.with_columns(pl.col("id").cast(pl.Float64)),
            schema=schema(),
            limits=limits(),
        )
    required = PolarsSchema(
        (replace(schema().fields[0], nullable=False), schema().fields[1])
    )
    with pytest.raises(PolarsReadError, match="NULL_NOT_ALLOWED"):
        polars_source_version(source, schema=required, limits=limits())
    for other, reason in [
        (replace(limits(), rows=1), "SOURCE_LIMIT"),
        (replace(limits(), columns=1), "SOURCE_LIMIT"),
        (replace(limits(), field_bytes=1), "FIELD_LIMIT"),
        (replace(limits(), staged_bytes=1), "STAGING_LIMIT"),
        (replace(limits(), batch_words=1), "RECORD_WORD_LIMIT"),
    ]:
        with pytest.raises(PolarsReadError, match=reason):
            polars_source_version(source, schema=schema(), limits=other)


def test_mutation_between_observations(monkeypatch):
    source = frame()
    original = polars_reader._observe
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            source.replace_column(0, pl.Series("id", [9, None, -3], dtype=pl.Int64))
        return result

    monkeypatch.setattr(polars_reader, "_observe", mutate)
    with pytest.raises(PolarsReadError, match="SOURCE_CHANGED"):
        polars_source_version(source, schema=schema(), limits=limits())


def test_rejects_wrong_contract_and_version():
    with pytest.raises(TypeError):
        polars_source_version(
            cast(pl.DataFrame, object()), schema=schema(), limits=limits()
        )
    with pytest.raises(TypeError):
        polars_source_version(
            frame(), schema=cast(PolarsSchema, object()), limits=limits()
        )
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        read_polars_batches(frame(), sha256_hex="BAD", schema=schema(), limits=limits())


def test_missing_dependency(monkeypatch):
    import builtins

    original = builtins.__import__

    def missing(name, *args, **kwargs):
        if name == "polars":
            raise ImportError("unavailable")
        return original(name, *args, **kwargs)

    source = frame()
    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(PolarsReadError, match="CAPABILITY_UNAVAILABLE"):
        polars_source_version(source, schema=schema(), limits=limits())


@pytest.mark.parametrize(
    "name,bad", [("id", "bad"), ("name", 4), ("name", "\ud800"), ("name", "é")]
)
def test_invalid_scalar_or_encoded_field_limit(monkeypatch, name, bad):
    source = frame()
    original = pl.Series.__getitem__

    def altered(column, index):
        if column.name == name and index == 0:
            return bad
        return original(column, index)

    monkeypatch.setattr(pl.Series, "__getitem__", altered)
    reason = "FIELD_LIMIT" if bad == "é" else "VALUE_INVALID"
    bound = replace(limits(), field_bytes=1) if bad == "é" else limits()
    with pytest.raises(PolarsReadError, match=reason):
        polars_source_version(source, schema=schema(), limits=bound)


def test_read_detects_change_between_observations(monkeypatch):
    source = frame()
    version = polars_source_version(source, schema=schema(), limits=limits())
    original = polars_reader._observe
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            source.replace_column(0, pl.Series("id", [9, None, -3], dtype=pl.Int64))
        return result

    monkeypatch.setattr(polars_reader, "_observe", mutate)
    with pytest.raises(PolarsReadError, match="SOURCE_CHANGED"):
        read_polars_batches(
            source, sha256_hex=version, schema=schema(), limits=limits()
        )


def test_read_rejects_missing_limits_and_changed_index(monkeypatch):
    source = frame()
    with pytest.raises(TypeError):
        read_polars_batches(
            source,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=cast(PolarsLimits, object()),
        )

    def changed(column, index):
        raise IndexError("changed")

    monkeypatch.setattr(pl.Series, "__getitem__", changed)
    with pytest.raises(PolarsReadError, match="SOURCE_CHANGED"):
        polars_source_version(source, schema=schema(), limits=limits())
