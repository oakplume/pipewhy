import json

import dask
import dask.dataframe as dd
import pandas as pd

from pipewhy.adapters.dask import DaskSource
from pipewhy.cli.capture import scan_source
from pipewhy.formats import (
    DaskLimits,
    DaskSchema,
    DaskWorkerLimits,
    PandasField,
    PandasLimits,
    PandasSchema,
    dask_source_version,
)
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke


def test_supervised_dask_snapshots_and_offline_diff(tmp_path):
    store = LocalSnapshotStore(tmp_path / "store")
    schema = DaskSchema(PandasSchema((PandasField(0, "amount", "Int64"),)))
    limits = DaskLimits(PandasLimits(10, 2, 100, 10000, 2, 1000), 1000000, 2)
    workers = DaskWorkerLimits(2 * 1024**3, 90000, 4000, 10000)
    for identifier, amount in (("a" * 32, 1), ("b" * 32, 2)):
        with dask.config.set({"dataframe.convert-string": False}):
            frame = dd.from_pandas(
                pd.DataFrame({"amount": pd.array([amount], dtype="Int64")}),
                npartitions=1,
            )
        version = dask_source_version(
            frame, schema=schema, limits=limits, worker_limits=workers
        )
        source = DaskSource("orders", frame, schema, limits, workers)
        snapshot = scan_source(
            source, store, version, snapshot_id=identifier, retain="value"
        )
        assert snapshot.metadata.coverage == "COMPLETE"
    del frame, source
    common = ["--store", str(tmp_path / "store"), "--format", "json"]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *common)
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *common)
    assert same.returncode == 0 and not same.stderr
    assert json.loads(same.stdout)["result"]["columns"]["status"] == [0, 0]


def test_worker_timeout_removes_staged_graph(tmp_path, monkeypatch):
    from tempfile import TemporaryDirectory
    import pytest
    from pipewhy.formats import DaskReadError
    from pipewhy.formats import dask_reader

    frame = dd.from_pandas(
        pd.DataFrame({"amount": pd.array([1], dtype="Int64")}), npartitions=1
    )
    schema = DaskSchema(PandasSchema((PandasField(0, "amount", "Int64"),)))
    limits = DaskLimits(PandasLimits(10, 2, 100, 10000, 2, 1000), 1000000, 2)
    worker = DaskWorkerLimits(2 * 1024**3, 1, 4000, 10000)
    monkeypatch.setattr(
        dask_reader,
        "TemporaryDirectory",
        lambda **kwargs: TemporaryDirectory(dir=tmp_path, **kwargs),
    )
    with pytest.raises(DaskReadError, match="DASK_WORKER_TIMEOUT"):
        dask_source_version(frame, schema=schema, limits=limits, worker_limits=worker)
    assert list(tmp_path.iterdir()) == []


def test_nondeterministic_partition_fails_without_partial_results(tmp_path):
    import pytest
    from pipewhy.formats import DaskReadError

    counter = tmp_path / "counter.txt"
    counter.write_text("0", encoding="ascii")

    @dask.delayed
    def changing_partition():
        value = int(counter.read_text(encoding="ascii")) + 1
        counter.write_text(str(value), encoding="ascii")
        return pd.DataFrame({"amount": pd.array([value], dtype="Int64")})

    meta = pd.DataFrame({"amount": pd.array([], dtype="Int64")})
    frame = dd.from_delayed([changing_partition()], meta=meta)
    schema = DaskSchema(PandasSchema((PandasField(0, "amount", "Int64"),)))
    limits = DaskLimits(PandasLimits(10, 2, 100, 10000, 2, 1000), 1000000, 2)
    workers = DaskWorkerLimits(2 * 1024**3, 90000, 4000, 10000)
    with pytest.raises(DaskReadError, match="DASK_SOURCE_CHANGED"):
        dask_source_version(frame, schema=schema, limits=limits, worker_limits=workers)
    assert counter.read_text(encoding="ascii") == "2"
