from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import json
import platform
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.parquet import ParquetSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    ParquetField,
    ParquetLimits,
    ParquetSchema,
    ParquetWorkerLimits,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)
pytestmark = pytest.mark.skipif(
    not SUPPORTED, reason="Qualified local worker platforms"
)


def configured(tmp_path, rows):
    table = pa.Table.from_pylist(
        rows,
        schema=pa.schema(
            [
                pa.field("amount", pa.int64(), nullable=False),
                pa.field("note", pa.string()),
            ]
        ),
    )
    output = BytesIO()
    pq.write_table(table, output, row_group_size=1, compression="zstd")
    content = output.getvalue()
    path = tmp_path / "orders.parquet"
    path.write_bytes(content)
    schema = ParquetSchema(
        (ParquetField(0, "amount", "int64"), ParquetField(1, "note", "text", True))
    )
    limits = ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 2, 1000, 100)
    memory = 512 * 1024 * 1024 if sys.platform == "win32" else 1024 * 1024 * 1024
    worker = ParquetWorkerLimits(memory, 15000, 4000, 10000)
    return (
        ParquetSource("orders", path, schema, limits, worker),
        LocalSnapshotStore(tmp_path / "store"),
        sha256(content).hexdigest(),
    )


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_capture_reopens_and_matches_independent_records(tmp_path, profile, retain):
    source, store, version = configured(
        tmp_path, [{"amount": -1, "note": "café"}, {"amount": 2, "note": None}]
    )
    snapshot = scan_source(source, store, version, profile=profile, retain=retain)
    source.path.unlink()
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
    assert snapshot.metadata.expected_records == snapshot.metadata.returned_records == 2
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.index.graph.context.failures == (UNKNOWN_LINEAGE_FAILURE,)
    assert (bundle.retained(1) is not None) == (retain == "value")
    assert (
        json.loads(bytes(snapshot.arrays["capture_metadata"]))["parquet_schema"]
        == source.schema.descriptor
    )


def test_schema_identity_controls_comparison_compatibility(tmp_path):
    source, store, version = configured(tmp_path, [{"amount": 1, "note": "x"}])
    first = load_capture(scan_source(source, store, version))
    changed_schema = ParquetSchema(
        (ParquetField(4, "amount", "int64"), ParquetField(1, "note", "text", True))
    )
    second = load_capture(
        scan_source(replace(source, schema=changed_schema), store, version)
    )
    assert (
        compare(first.observations, second.observations).overall is Status.INCOMPARABLE
    )


def test_wrong_version_is_unavailable_and_retains_no_partial_records(tmp_path):
    source, store, _ = configured(tmp_path, [{"amount": 1, "note": "private-value"}])
    snapshot = scan_source(source, store, "0" * 64, retain="value")
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert (
        snapshot.metadata.expected_records is None
        and snapshot.metadata.returned_records == 0
    )
    assert snapshot.metadata.failures == ("1:PARQUET_SOURCE_VERSION_MISMATCH",)
    assert not snapshot.arrays["record_words"]
    assert "private-value" not in repr(snapshot.metadata.failures)
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    assert bundle.retained(1) is None


def test_reopen_rejects_changed_schema_and_namespace(tmp_path):
    source, store, version = configured(tmp_path, [{"amount": 1, "note": "x"}])
    snapshot = scan_source(source, store, version)
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    control["parquet_schema"]["fields"][0]["id"] = 17
    altered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "capture_metadata": memoryview(canonical_json(control)),
        }
    )
    with pytest.raises(ValueError, match="identities"):
        load_capture(altered)
    with pytest.raises(ValueError, match="identities"):
        load_capture(
            snapshot._replace(
                metadata=replace(
                    snapshot.metadata, source_namespace="pipewhy.parquet.v1:../bad"
                )
            )
        )
