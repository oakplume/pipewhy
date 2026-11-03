import json

import dask.array as da
import numpy as np

from pipewhy.adapters.dask import DaskArraySource
from pipewhy.cli.capture import scan_source
from pipewhy.formats import (
    DaskArrayLimits,
    DaskArraySchema,
    DaskWorkerLimits,
    NumpyLimits,
    NumpySchema,
    dask_array_source_version,
)
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke


def test_supervised_dask_array_snapshots_and_offline_diff(tmp_path):
    store = LocalSnapshotStore(tmp_path / "store")
    schema = DaskArraySchema(NumpySchema((0,), "little", 1))
    limits = DaskArrayLimits(NumpyLimits(10, 2, 10000, 2, 1000), 1000000, 2)
    workers = DaskWorkerLimits(2 * 1024**3, 90000, 4000, 10000)
    for identifier, amount in (("a" * 32, 1), ("b" * 32, 2)):
        source_array = da.from_array(np.array([amount], dtype="<i8"), chunks=1)
        version = dask_array_source_version(
            source_array, schema=schema, limits=limits, worker_limits=workers
        )
        source = DaskArraySource("orders", source_array, schema, limits, workers)
        snapshot = scan_source(
            source, store, version, snapshot_id=identifier, retain="value"
        )
        assert snapshot.metadata.coverage == "COMPLETE"
    del source_array, source
    common = ["--store", str(tmp_path / "store"), "--format", "json"]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *common)
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *common)
    assert same.returncode == 0 and not same.stderr
    assert json.loads(same.stdout)["result"]["columns"]["status"] == [0, 0]
