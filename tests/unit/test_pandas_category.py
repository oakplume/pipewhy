from dataclasses import replace

import pandas as pd
import pytest

from pipewhy.adapters.pandas import PandasAdapter, PandasSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    PandasField,
    PandasLimits,
    PandasSchema,
    PandasSeriesSchema,
    pandas_source_version,
)
from pipewhy.formats.pandas_reader import PandasReadError
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def configured(categories=("red", "blue"), ordered=True):
    labels = pd.Index(
        pd.array(
            list(categories), dtype=pd.StringDtype(storage="python", na_value=pd.NA)
        )
    )
    dtype = pd.CategoricalDtype(categories=labels, ordered=ordered)
    frame = pd.DataFrame({"color": pd.Categorical(["blue", None, "red"], dtype=dtype)})
    schema = PandasSchema(
        (PandasField(0, "color", "category-string", True, categories, ordered),)
    )
    return frame, schema, PandasLimits(10, 2, 100, 10000, 2, 1000)


@pytest.mark.parametrize("profile", list(Profile))
def test_categories_and_missing_capture_and_reopen(tmp_path, profile):
    frame, schema, limits = configured()
    assert PandasSchema.from_descriptor(schema.descriptor) == schema
    series_schema = PandasSeriesSchema(schema.fields[0])
    assert PandasSeriesSchema.from_descriptor(series_schema.descriptor) == series_schema
    version = pandas_source_version(frame, schema=schema, limits=limits)
    source = PandasSource("colors", frame, schema, limits)
    assert PandasAdapter(source).capabilities().scalar_types == ("text",)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(source, store, version, profile=profile, retain="value")
    context = FingerprintContext(schema.identity, profile.identity, Mode.MULTISET)
    expected = fingerprint(
        [
            encode_record([(0, value)], profile=profile)
            for value in ("blue", None, "red")
        ],
        context,
    )
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert bundle.retained(1) is not None
    assert snapshot.metadata.coverage == "COMPLETE"


def test_category_metadata_controls_identity_and_must_match_source():
    frame, schema, limits = configured()
    different = PandasSchema((replace(schema.fields[0], categories=("blue", "red")),))
    assert schema.identity != different.identity
    assert (
        schema.identity
        != PandasSchema((replace(schema.fields[0], ordered=False),)).identity
    )
    for other in (different, PandasSchema((replace(schema.fields[0], ordered=False),))):
        with pytest.raises(PandasReadError, match="DTYPE_UNSUPPORTED"):
            pandas_source_version(frame, schema=other, limits=limits)
    plain = frame.copy()
    plain["color"] = pd.Categorical(
        ["blue", None, "red"], categories=["red", "blue"], ordered=True
    )
    with pytest.raises(PandasReadError, match="DTYPE_UNSUPPORTED"):
        pandas_source_version(plain, schema=schema, limits=limits)


def test_category_null_and_metadata_limits():
    frame, schema, limits = configured()
    with pytest.raises(PandasReadError, match="NULL_NOT_ALLOWED"):
        pandas_source_version(
            frame,
            schema=PandasSchema((replace(schema.fields[0], nullable=False),)),
            limits=limits,
        )
    with pytest.raises(PandasReadError, match="FIELD_LIMIT"):
        pandas_source_version(
            frame, schema=schema, limits=replace(limits, field_bytes=2)
        )
    with pytest.raises(PandasReadError, match="STAGING_LIMIT"):
        pandas_source_version(
            frame, schema=schema, limits=replace(limits, staged_bytes=10)
        )


def test_invalid_category_schema_and_descriptor():
    with pytest.raises(ValueError):
        PandasField(0, "x", "category-string")
    with pytest.raises(ValueError):
        PandasField(0, "x", "category-string", True, ("a", "a"), True)
    with pytest.raises(ValueError):
        PandasField(0, "x", "int64", False, ("a",), True)
    with pytest.raises(UnicodeEncodeError):
        PandasField(0, "x", "category-string", True, ("\ud800",), True)
    _, schema, _ = configured()
    doc = schema.descriptor
    doc["fields"][0]["categories"] = "not a list"
    with pytest.raises(ValueError):
        PandasSchema.from_descriptor(doc)
