from dataclasses import replace
import json
from typing import cast

import polars as pl
import pytest

from pipewhy.adapters.polars import PolarsAdapter, PolarsSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    PolarsField,
    PolarsLimits,
    PolarsSchema,
    polars_source_version,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json


def configured(tmp_path):
    frame = pl.DataFrame(
        {
            "amount": pl.Series([-1, 2], dtype=pl.Int64),
            "note": pl.Series(["café", None], dtype=pl.String),
        }
    )
    schema = PolarsSchema(
        (
            PolarsField(0, "amount", "int64"),
            PolarsField(1, "note", "string", True),
        )
    )
    limits = PolarsLimits(20, 4, 128, 4096, 10, 1000)
    source = PolarsSource("orders", frame, schema, limits)
    return (
        source,
        LocalSnapshotStore(tmp_path / "store"),
        polars_source_version(frame, schema=schema, limits=limits),
    )


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_capture_reopens_and_matches_independent_records(tmp_path, profile, retain):
    source, store, version = configured(tmp_path)
    snapshot = scan_source(source, store, version, profile=profile, retain=retain)
    source.frame.replace_column(0, pl.Series("amount", [99, 2], dtype=pl.Int64))
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    context = FingerprintContext(
        source.schema.identity, profile.identity, Mode.MULTISET
    )
    expected = fingerprint(
        [
            encode_record([(0, -1), (1, "café")], profile=profile),
            encode_record([(0, 2), (1, None)], profile=profile),
        ],
        context,
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.returned_records == 2
    assert (bundle.retained(1) is not None) == (retain == "value")
    assert (
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["polars_schema"]
        == source.schema.descriptor
    )


def test_stale_version_is_unavailable_without_partial_records(tmp_path):
    source, store, version = configured(tmp_path)
    source.frame.replace_column(0, pl.Series("amount", [7, 2], dtype=pl.Int64))
    snapshot = scan_source(source, store, version, retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:POLARS_SOURCE_VERSION_MISMATCH",)
    assert not snapshot.arrays["record_words"]
    assert load_capture(snapshot).retained(1) is None


def test_schema_identity_and_reopening_validation(tmp_path):
    source, store, version = configured(tmp_path)
    first = scan_source(source, store, version)
    schema = PolarsSchema(
        (
            PolarsField(3, "amount", "int64"),
            PolarsField(1, "note", "string", True),
        )
    )
    other = replace(source, schema=schema)
    second = scan_source(
        other,
        store,
        polars_source_version(other.frame, schema=schema, limits=other.limits),
    )
    assert (
        compare(
            load_capture(first).observations, load_capture(second).observations
        ).overall
        is Status.INCOMPARABLE
    )
    control = json.loads(bytes(first.arrays["capture_metadata"]))
    control["polars_schema"]["fields"][0]["id"] = 17
    altered = first._replace(
        arrays={**first.arrays, "capture_metadata": memoryview(canonical_json(control))}
    )
    with pytest.raises(ValueError, match="identities"):
        load_capture(altered)


def test_adapter_contract_and_validation(tmp_path):
    source, _, version = configured(tmp_path)
    adapter = PolarsAdapter(source)
    assert source.kind == "polars"
    assert source.namespace == "pipewhy.polars.v1:orders"
    assert adapter.capabilities().consistency == "verified-memory-sha256"
    assert adapter.discover().namespace == source.namespace
    assert adapter.lineage().failures
    assert len(list(adapter.read(1, version, batch_size=1))) == 2
    with pytest.raises(ValueError):
        PolarsAdapter(cast(PolarsSource, object()))
    with pytest.raises(ValueError):
        replace(source, source_id="../bad")
    with pytest.raises(ValueError):
        replace(source, schema=object())
