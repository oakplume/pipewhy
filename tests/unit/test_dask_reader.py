from dataclasses import replace
from typing import cast

import dask
import dask.dataframe as dd
import pandas as pd
import pytest

from pipewhy.adapters.dask import DaskAdapter, DaskSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    DaskLimits,
    DaskReadError,
    DaskSchema,
    DaskWorkerLimits,
    PandasField,
    PandasLimits,
    PandasSchema,
    dask_source_version,
    read_dask_batches,
)
from pipewhy.formats import dask_reader
from pipewhy.formats._dask_worker import execute_staged_worker
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def frame():
    source = pd.DataFrame(
        {
            "id": pd.array([1, pd.NA, -3], dtype="Int64"),
            "name": pd.array(
                ["café", "x", None],
                dtype=pd.StringDtype(storage="python", na_value=pd.NA),
            ),
        }
    )
    with dask.config.set({"dataframe.convert-string": False}):
        return dd.from_pandas(source, npartitions=2, sort=False)


def schema():
    return DaskSchema(
        PandasSchema(
            (
                PandasField(1, "id", "Int64", True),
                PandasField(2, "name", "string-python", True),
            )
        )
    )


def limits():
    return DaskLimits(PandasLimits(10, 4, 100, 10000, 2, 1000), 1000000, 4)


def worker():
    return DaskWorkerLimits(2 * 1024**3, 90000, 4000, 10000)


@pytest.fixture
def local_worker(monkeypatch):
    def execute(directory, worker_limits, *, kind):
        assert kind == "dask"
        if execute_staged_worker(directory):
            raise WorkerLimitError("WORKER_FAILED")

    monkeypatch.setattr(dask_reader, "launch_worker", execute)


def rows(batches):
    output = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        output.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return output


@pytest.mark.parametrize("profile", list(Profile))
def test_partitioned_capture_reopens_with_independent_records(
    tmp_path, profile, local_worker
):
    data = frame()
    version = dask_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    expected = [[(1, 1), (2, "café")], [(1, None), (2, "x")], [(1, -3), (2, None)]]
    batches = read_dask_batches(
        data,
        sha256_hex=version,
        schema=schema(),
        limits=limits(),
        worker_limits=worker(),
        profile=profile,
    )
    assert rows(batches) == [
        tuple(encode_record(row, profile=profile).words) for row in expected
    ]
    source = DaskSource("rows", data, schema(), limits(), worker())
    assert (
        DaskAdapter(source).capabilities().consistency
        == "verified-local-compute-sha256"
    )
    assert DaskAdapter(source).discover().namespace == source.namespace
    assert DaskAdapter(source).lineage().failures
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(source, store, version, profile=profile, retain="value")
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    context = FingerprintContext(schema().identity, profile.identity, Mode.MULTISET)
    assert bundle.observations._state(bundle.observations._position(1)) == fingerprint(
        [encode_record(row, profile=profile) for row in expected], context
    )
    assert snapshot.metadata.coverage == "COMPLETE"
    assert bundle.retained(1) is not None


def test_schema_roundtrip_and_rejections():
    original = schema()
    assert DaskSchema.from_descriptor(original.descriptor) == original
    for value in (
        None,
        {},
        {**original.descriptor, "format": "other"},
        {**original.descriptor, "version": True},
    ):
        with pytest.raises(ValueError):
            DaskSchema.from_descriptor(value)
    with pytest.raises(ValueError):
        DaskSchema(cast(PandasSchema, object()))
    with pytest.raises(ValueError):
        DaskSchema(original.pandas_schema, "unordered")
    with pytest.raises(ValueError):
        DaskSchema(PandasSchema((PandasField(1, "v", "float64"),)))
    for value in (0, -1, True, 2**63):
        with pytest.raises(ValueError):
            DaskLimits(limits().pandas, value, 2)
    with pytest.raises(ValueError):
        DaskLimits(cast(PandasLimits, object()), 1, 1)


def test_missing_and_invalid_inputs(local_worker):
    data = frame()
    with pytest.raises(TypeError):
        dask_source_version(
            cast(dd.DataFrame, object()),
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(TypeError):
        dask_source_version(
            data,
            schema=cast(DaskSchema, object()),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        read_dask_batches(
            data,
            sha256_hex="bad",
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="PARTITION_LIMIT"):
        dask_source_version(
            data,
            schema=schema(),
            limits=replace(limits(), partitions=1),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="SCHEMA_MISMATCH"):
        dask_source_version(
            data[["name", "id"]],
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="SOURCE_LIMIT"):
        dask_source_version(
            data,
            schema=schema(),
            limits=replace(limits(), pandas=replace(limits().pandas, columns=1)),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="GRAPH_LIMIT"):
        dask_source_version(
            data,
            schema=schema(),
            limits=replace(limits(), graph_bytes=10),
            worker_limits=worker(),
        )


def test_global_row_and_staging_limits_and_stale_hash(local_worker):
    data = frame()
    version = dask_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    with pytest.raises(DaskReadError, match="SOURCE_VERSION_MISMATCH"):
        read_dask_batches(
            data,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="SOURCE_LIMIT"):
        dask_source_version(
            data,
            schema=schema(),
            limits=replace(limits(), pandas=replace(limits().pandas, rows=2)),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="STAGING_LIMIT"):
        dask_source_version(
            data,
            schema=schema(),
            limits=replace(limits(), pandas=replace(limits().pandas, staged_bytes=100)),
            worker_limits=worker(),
        )


def test_worker_error_is_explicit_and_no_partial_snapshot(tmp_path, monkeypatch):
    data = frame()

    def fail(*args, **kwargs):
        raise WorkerLimitError("WORKER_TIMEOUT")

    monkeypatch.setattr(dask_reader, "launch_worker", fail)
    source = DaskSource("rows", data, schema(), limits(), worker())
    snapshot = scan_source(
        source, LocalSnapshotStore(tmp_path / "store"), "0" * 64, retain="value"
    )
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.failures == ("1:DASK_WORKER_TIMEOUT",)
    assert not snapshot.arrays["record_words"]
    assert load_capture(snapshot).retained(1) is None


def test_detects_mutation_between_observations(monkeypatch, local_worker):
    data = frame()
    version = dask_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    original = dask_reader._observe
    calls = 0

    def changed(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 2:
            return replace(result, version="f" * 64)
        return result

    monkeypatch.setattr(dask_reader, "_observe", changed)
    with pytest.raises(DaskReadError, match="SOURCE_CHANGED"):
        read_dask_batches(
            data,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


def test_source_and_adapter_validate_contract():
    source = DaskSource("rows", frame(), schema(), limits(), worker())
    assert source.kind == "dask"
    assert source.namespace == "pipewhy.dask.v1:rows"
    with pytest.raises(ValueError):
        replace(source, source_id="../bad")
    with pytest.raises(ValueError):
        replace(source, schema=cast(DaskSchema, object()))
    with pytest.raises(ValueError):
        replace(source, worker_limits=cast(DaskWorkerLimits, object()))
    with pytest.raises(ValueError):
        DaskAdapter(cast(DaskSource, object()))


def test_missing_dependency(monkeypatch):
    import builtins

    original = builtins.__import__
    data = frame()

    def missing(name, *args, **kwargs):
        if name == "cloudpickle":
            raise ImportError("unavailable")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(DaskReadError, match="CAPABILITY_UNAVAILABLE"):
        dask_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )


def test_graph_planning_and_serialization_errors_are_sanitized(monkeypatch):
    import cloudpickle

    data = frame()

    def fail(*args, **kwargs):
        raise RuntimeError("secret-value")

    monkeypatch.setattr(dd.DataFrame, "to_delayed", fail)
    with pytest.raises(DaskReadError, match="DASK_GRAPH_INVALID") as error:
        dask_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )
    assert "secret-value" not in str(error.value)
    monkeypatch.undo()
    monkeypatch.setattr(cloudpickle, "dump", fail)
    with pytest.raises(DaskReadError, match="DASK_GRAPH_INVALID") as error:
        dask_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )
    assert "secret-value" not in str(error.value)


def test_bounded_graph_writer_handles_partial_writes():
    from io import BytesIO

    class ShortWrite(BytesIO):
        def write(self, value):
            return super().write(value[:1])

    writer = dask_reader._BoundedWriter(ShortWrite(), 10)
    with pytest.raises(OSError, match="incomplete"):
        writer.write(b"abc")
    writer = dask_reader._BoundedWriter(BytesIO(), 1)
    with pytest.raises(DaskReadError, match="GRAPH_LIMIT"):
        writer.write(b"ab")


@pytest.mark.parametrize(
    "contents",
    [
        b"{}",
        b"not json",
        b"x" * 1025,
        b'{"version":"bad","rows":0}',
        b'{"version":"' + b"0" * 64 + b'","rows":true}',
    ],
)
def test_rejects_invalid_worker_metadata(tmp_path, contents):
    path = tmp_path / "result.json"
    path.write_bytes(contents)
    with pytest.raises((ValueError, DaskReadError)):
        dask_reader._read_result(path)


def test_detects_wrong_frame_output_and_total_output_budget(monkeypatch, local_worker):
    original = dask_reader.launch_worker

    def corrupt(directory, worker_limits, *, kind):
        original(directory, worker_limits, kind=kind)
        (directory / "frames.bin").write_bytes(b"broken")

    monkeypatch.setattr(dask_reader, "launch_worker", corrupt)
    with pytest.raises(DaskReadError, match="WORKER_OUTPUT_INVALID"):
        dask_source_version(
            frame(), schema=schema(), limits=limits(), worker_limits=worker()
        )


def test_wrong_dtype_and_field_limit_report_worker_errors(local_worker):
    source = frame().astype({"id": "float64"})
    with pytest.raises(DaskReadError, match="DTYPE_UNSUPPORTED"):
        dask_source_version(
            source, schema=schema(), limits=limits(), worker_limits=worker()
        )
    small = replace(limits(), pandas=replace(limits().pandas, field_bytes=1))
    with pytest.raises(DaskReadError, match="FIELD_LIMIT"):
        dask_source_version(
            frame(), schema=schema(), limits=small, worker_limits=worker()
        )


def test_version_detects_changed_observation(monkeypatch, local_worker):
    original = dask_reader._observe
    calls = 0

    def changed(*args, **kwargs):
        nonlocal calls
        value = original(*args, **kwargs)
        calls += 1
        return replace(value, version="f" * 64) if calls == 2 else value

    monkeypatch.setattr(dask_reader, "_observe", changed)
    with pytest.raises(DaskReadError, match="SOURCE_CHANGED"):
        dask_source_version(
            frame(), schema=schema(), limits=limits(), worker_limits=worker()
        )


def test_read_rejects_wrong_limits():
    with pytest.raises(TypeError):
        read_dask_batches(
            frame(),
            sha256_hex="0" * 64,
            schema=schema(),
            limits=cast(DaskLimits, object()),
            worker_limits=worker(),
        )


def test_rejects_oversized_worker_schema_before_execution(monkeypatch):
    name = "a" * 70000
    source = dd.from_pandas(
        pd.DataFrame({name: pd.array([1], dtype="Int64")}), npartitions=1
    )
    declared = DaskSchema(PandasSchema((PandasField(0, name, "Int64"),)))

    def should_not_run(*args, **kwargs):
        pytest.fail("worker must not start for an oversized request")

    monkeypatch.setattr(dask_reader, "launch_worker", should_not_run)
    with pytest.raises(DaskReadError, match="DASK_SCHEMA_LIMIT"):
        dask_source_version(
            source, schema=declared, limits=limits(), worker_limits=worker()
        )


def test_worker_row_count_must_match_frames(monkeypatch, local_worker):
    import json

    original = dask_reader.launch_worker

    def corrupt(directory, worker_limits, *, kind):
        original(directory, worker_limits, kind=kind)
        path = directory / "result.json"
        result = json.loads(path.read_bytes())
        result["rows"] += 1
        path.write_text(json.dumps(result), encoding="utf-8")

    monkeypatch.setattr(dask_reader, "launch_worker", corrupt)
    with pytest.raises(DaskReadError, match="WORKER_OUTPUT_INVALID"):
        dask_source_version(
            frame(), schema=schema(), limits=limits(), worker_limits=worker()
        )


def test_partition_list_must_match_declared_count(monkeypatch):
    data = frame()
    monkeypatch.setattr(dd.DataFrame, "to_delayed", lambda *args, **kwargs: [])
    with pytest.raises(DaskReadError, match="SOURCE_CHANGED"):
        dask_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )


def test_graph_metadata_errors_are_sanitized(monkeypatch):
    data = frame()

    def fail(instance):
        raise RuntimeError("private path")

    monkeypatch.setattr(dd.DataFrame, "npartitions", property(fail))
    with pytest.raises(DaskReadError, match="DASK_GRAPH_INVALID") as error:
        dask_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )
    assert "private path" not in str(error.value)
