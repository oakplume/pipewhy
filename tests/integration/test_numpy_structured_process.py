import csv
from hashlib import sha256
from io import StringIO
import json

import numpy as np

from pipewhy.adapters.numpy import NumpyStructuredSource
from pipewhy.cli.capture import scan_source
from pipewhy.formats import (
    NumpyLimits,
    NumpyStructuredField,
    NumpyStructuredSchema,
    numpy_structured_source_version,
)
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke


def test_numpy_structured_snapshots_diff_and_export_without_original_data(tmp_path):
    store = LocalSnapshotStore(tmp_path / "store")
    schema = NumpyStructuredSchema(
        (NumpyStructuredField(0, "amount", "int64", "little"),)
    )
    limits = NumpyLimits(10, 2, 10000, 2, 1000)
    for identifier, amount in (("a" * 32, 1), ("b" * 32, 2)):
        frame = np.array([(amount,)], dtype=[("amount", "<i8")])
        source = NumpyStructuredSource("orders", frame, schema, limits)
        version = numpy_structured_source_version(frame, schema=schema, limits=limits)
        snapshot = scan_source(
            source, store, version, snapshot_id=identifier, retain="value"
        )
        assert snapshot.metadata.coverage == "COMPLETE"
    del source, frame
    common = ["--store", str(tmp_path / "store")]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *common, "--format", "json")
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *common, "--format", "json")
    assert same.returncode == 0 and not same.stderr
    assert json.loads(same.stdout)["result"]["columns"]["status"] == [0, 0]
    metadata = tmp_path / "diff.metadata.json"
    exported = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        *common,
        "--format",
        "csv",
        "--metadata",
        str(metadata),
    )
    assert exported.returncode == 1 and not exported.stderr
    assert (
        json.loads(metadata.read_bytes())["primary"]["sha256"]
        == sha256(exported.stdout).hexdigest()
    )
    assert [
        int(row["status"])
        for row in csv.DictReader(StringIO(exported.stdout.decode("utf-8")))
    ] == [1, 1]
