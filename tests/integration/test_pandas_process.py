import csv
from hashlib import sha256
from io import StringIO
import json

import pandas as pd

from pipewhy.adapters.pandas import PandasSource
from pipewhy.cli.capture import scan_source
from pipewhy.formats import (
    PandasField,
    PandasLimits,
    PandasSchema,
    pandas_source_version,
)
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke


def test_pandas_snapshots_diff_and_export_without_original_data(tmp_path):
    store = LocalSnapshotStore(tmp_path / "store")
    schema = PandasSchema((PandasField(0, "amount", "Int64"),))
    limits = PandasLimits(10, 2, 100, 10000, 2, 1000)
    for identifier, amount in (("a" * 32, 1), ("b" * 32, 2)):
        frame = pd.DataFrame({"amount": pd.array([amount], dtype="Int64")})
        source = PandasSource("orders", frame, schema, limits)
        version = pandas_source_version(frame, schema=schema, limits=limits)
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
