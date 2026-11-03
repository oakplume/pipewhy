from hashlib import sha256

import pytest

from pipewhy.adapters.csv import CsvSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.formats import CsvField, CsvLimits, CsvSchema
from pipewhy.snapshots import LocalSnapshotStore


@pytest.mark.parametrize(
    "payload,kind,limits,reason",
    [
        (
            b"x\n1\nprivate-value\n",
            "int64",
            CsvLimits(4096, 1024, 256, 16, 1, 1024, 100),
            "CSV_INVALID_VALUE",
        ),
        (
            b"x\na\nb\n",
            "text",
            CsvLimits(4096, 1024, 256, 16, 1, 1024, 1),
            "CSV_RECORD_COUNT_LIMIT",
        ),
        (
            b"x\na\ntoo-long\n",
            "text",
            CsvLimits(4096, 1024, 3, 16, 1, 1024, 100),
            "CSV_FIELD_LIMIT",
        ),
        (
            b"x\na\nb\n",
            "text",
            CsvLimits(5, 1024, 256, 16, 1, 1024, 100),
            "CSV_SOURCE_LIMIT",
        ),
    ],
)
def test_csv_failures_never_publish_partial_values_or_fingerprints(
    tmp_path, payload, kind, limits, reason
):
    path = tmp_path / "source.csv"
    path.write_bytes(payload)
    source = CsvSource("failure", path, CsvSchema((CsvField(0, "x", kind),)), limits)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(
        source, store, sha256(payload).hexdigest(), retain="value", batch_size=1
    )
    path.unlink()
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.expected_records is None
    assert snapshot.metadata.returned_records == 0
    assert snapshot.metadata.failures == ("1:" + reason,)
    assert "private-value" not in str(snapshot.metadata.to_dict())
    assert not snapshot.arrays["c6_fingerprint_words"]
    assert all(
        not snapshot.arrays["record_" + name]
        for name in ("artifact_id", "words", "offsets", "lengths")
    )
    assert bundle.retained(1) is None
    assert bundle.index.graph.context.coverage == "UNKNOWN"
