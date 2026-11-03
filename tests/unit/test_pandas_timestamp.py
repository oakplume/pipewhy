from datetime import datetime, timezone
from zoneinfo import ZoneInfo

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
    pandas_source_version,
)
from pipewhy.formats.pandas_reader import PandasReadError
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def configuration(tz=timezone.utc, unit="us"):
    dtype = pd.DatetimeTZDtype(unit=unit, tz=tz)
    data = pd.DataFrame(
        {
            "when": pd.array(
                [datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc), pd.NaT],
                dtype=dtype,
            )
        }
    )
    schema = PandasSchema((PandasField(0, "when", "datetime-us-utc", True),))
    limits = PandasLimits(10, 2, 100, 10000, 2, 1000)
    return data, schema, limits


@pytest.mark.parametrize("profile", list(Profile))
def test_utc_microseconds_and_nat_capture_and_reopen(tmp_path, profile):
    frame, schema, limits = configuration()
    version = pandas_source_version(frame, schema=schema, limits=limits)
    source = PandasSource("time", frame, schema, limits)
    assert PandasAdapter(source).capabilities().scalar_types == ("timestamp",)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(source, store, version, profile=profile, retain="value")
    context = FingerprintContext(schema.identity, profile.identity, Mode.MULTISET)
    expected = fingerprint(
        [
            encode_record(
                [(0, datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc))],
                profile=profile,
            ),
            encode_record([(0, None)], profile=profile),
        ],
        context,
    )
    assert (
        load_capture(snapshot).observations._state(
            load_capture(snapshot).observations._position(1)
        )
        == expected
    )
    assert snapshot.metadata.coverage == "COMPLETE"
    assert (
        load_capture(store.open(snapshot.metadata.snapshot_id)).retained(1) is not None
    )


def test_timestamp_rejects_wrong_zone_unit_and_null_policy():
    for frame, schema, limits in (
        configuration(tz=ZoneInfo("America/Chicago")),
        configuration(unit="ns"),
    ):
        with pytest.raises(PandasReadError, match="DTYPE_UNSUPPORTED"):
            pandas_source_version(frame, schema=schema, limits=limits)
    frame, _, limits = configuration()
    required = PandasSchema((PandasField(0, "when", "datetime-us-utc"),))
    with pytest.raises(PandasReadError, match="NULL_NOT_ALLOWED"):
        pandas_source_version(frame, schema=required, limits=limits)


def test_timestamp_distinguishes_naive_values():
    frame, schema, limits = configuration()
    frame["when"] = frame["when"].dt.tz_localize(None)
    with pytest.raises(PandasReadError, match="DTYPE_UNSUPPORTED"):
        pandas_source_version(frame, schema=schema, limits=limits)


def test_zoneinfo_schema_preserves_dst_fold_and_reopens(tmp_path):
    zone = ZoneInfo("America/Chicago")
    first = datetime(2025, 11, 2, 1, 30, tzinfo=zone, fold=0)
    second = datetime(2025, 11, 2, 1, 30, tzinfo=zone, fold=1)
    dtype = pd.DatetimeTZDtype(unit="us", tz=zone)
    frame = pd.DataFrame({"when": pd.array([first, second, pd.NaT], dtype=dtype)})
    field = PandasField(
        0, "when", "datetime-us-zoneinfo", True, timezone_key="America/Chicago"
    )
    schema = PandasSchema((field,))
    assert PandasSchema.from_descriptor(schema.descriptor) == schema
    limits = PandasLimits(10, 2, 100, 10000, 2, 1000)
    version = pandas_source_version(frame, schema=schema, limits=limits)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(
        PandasSource("events", frame, schema, limits), store, version, retain="value"
    )
    context = FingerprintContext(
        schema.identity, Profile.STRICT.identity, Mode.MULTISET
    )
    expected = fingerprint(
        [encode_record([(0, value)]) for value in (first, second, None)], context
    )
    assert encode_record([(0, first)]).words != encode_record([(0, second)]).words
    observations = load_capture(store.open(snapshot.metadata.snapshot_id)).observations
    assert observations._state(observations._position(1)) == expected
    assert snapshot.metadata.coverage == "COMPLETE"


def test_zoneinfo_rejects_ambiguous_or_wrong_zone():
    with pytest.raises(ValueError, match="timezone key"):
        PandasField(0, "when", "datetime-us-zoneinfo")
    with pytest.raises(ValueError, match="timezone key"):
        PandasField(0, "when", "datetime-us-zoneinfo", timezone_key="../escape")
    with pytest.raises(ValueError, match="zoneinfo"):
        PandasField(0, "when", "int64", timezone_key="UTC")
    zone = ZoneInfo("America/Chicago")
    frame = pd.DataFrame(
        {
            "when": pd.array(
                [datetime(2025, 1, 1, tzinfo=zone)],
                dtype=pd.DatetimeTZDtype(unit="us", tz=zone),
            )
        }
    )
    schema = PandasSchema(
        (PandasField(0, "when", "datetime-us-zoneinfo", timezone_key="UTC"),)
    )
    with pytest.raises(PandasReadError, match="DTYPE_UNSUPPORTED"):
        pandas_source_version(
            frame, schema=schema, limits=PandasLimits(10, 2, 100, 10000, 2, 1000)
        )
    matching = PandasSchema(
        (
            PandasField(
                0, "when", "datetime-us-zoneinfo", timezone_key="America/Chicago"
            ),
        )
    )
    with pytest.raises(PandasReadError, match="FIELD_LIMIT"):
        pandas_source_version(
            frame, schema=matching, limits=PandasLimits(10, 2, 3, 10000, 2, 1000)
        )
