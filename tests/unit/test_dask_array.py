from dataclasses import replace
from typing import cast

import dask
import dask.array as da
import numpy as np
import pytest

from pipewhy.adapters.dask import DaskArrayAdapter, DaskArraySource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    DaskArrayLimits,
    DaskArraySchema,
    DaskReadError,
    DaskWorkerLimits,
    NumpyLimits,
    NumpySchema,
    dask_array_source_version,
    read_dask_array_batches,
)
from pipewhy.formats import dask_reader
from pipewhy.formats._dask_worker import execute_staged_worker
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def source():
    return da.from_array(
        np.array([[1, -2], [3, 4], [5, 6]], dtype=">i8"), chunks=(2, 2)
    )


def schema():
    return DaskArraySchema(NumpySchema((4, 7), "big", 2))


def limits():
    return DaskArrayLimits(NumpyLimits(10, 4, 10000, 1, 1000), 1000000, 4)


def worker():
    return DaskWorkerLimits(2 * 1024**3, 90000, 4000, 10000)


@pytest.fixture
def local_worker(monkeypatch):
    def execute(directory, worker_limits, *, kind):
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
def test_row_chunks_and_offline_capture(tmp_path, local_worker, profile):
    data = source()
    version = dask_array_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    expected = [[(4, 1), (7, -2)], [(4, 3), (7, 4)], [(4, 5), (7, 6)]]
    batches = read_dask_array_batches(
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
    store = LocalSnapshotStore(tmp_path / "store")
    configured = DaskArraySource("matrix", data, schema(), limits(), worker())
    assert configured.kind == "dask-array"
    assert DaskArrayAdapter(configured).capabilities().scalar_types == ("int64",)
    assert (
        DaskArrayAdapter(configured).discover().namespace
        == "pipewhy.dask-array.v1:matrix"
    )
    assert DaskArrayAdapter(configured).lineage().failures
    snap = scan_source(configured, store, version, profile=profile, retain="value")
    observations = load_capture(store.open(snap.metadata.snapshot_id)).observations
    context = FingerprintContext(schema().identity, profile.identity, Mode.MULTISET)
    assert observations._state(observations._position(1)) == fingerprint(
        [encode_record(row, profile=profile) for row in expected], context
    )
    assert snap.metadata.coverage == "COMPLETE"


@pytest.mark.parametrize(
    "dtype,order,values",
    [
        ("uint64", "little", [0, 2**64 - 1]),
        ("float64", "big", [-0.0, 3.5]),
        ("bool", "not-applicable", [True, False]),
    ],
)
def test_supported_scalar_types(dtype, order, values, local_worker):
    code = {"uint64": "u8", "float64": "f8", "bool": "?"}[dtype]
    prefix = {"little": "<", "big": ">", "not-applicable": "|"}[order]
    data = da.from_array(np.array(values, dtype=prefix + code), chunks=1)
    declared = DaskArraySchema(NumpySchema((0,), order, 1, dtype))
    version = dask_array_source_version(
        data, schema=declared, limits=limits(), worker_limits=worker()
    )
    actual = read_dask_array_batches(
        data,
        sha256_hex=version,
        schema=declared,
        limits=limits(),
        worker_limits=worker(),
    )
    assert rows(actual) == [tuple(encode_record([(0, v)]).words) for v in values]


def test_schema_roundtrip_and_invalid_contracts():
    original = schema()
    assert DaskArraySchema.from_descriptor(original.descriptor) == original
    for value in (
        None,
        {},
        {**original.descriptor, "version": True},
        {**original.descriptor, "format": "other"},
    ):
        with pytest.raises(ValueError):
            DaskArraySchema.from_descriptor(value)
    with pytest.raises(ValueError):
        DaskArraySchema(cast(NumpySchema, object()))
    with pytest.raises(ValueError):
        DaskArraySchema(original.numpy_schema, "unknown")
    with pytest.raises(ValueError):
        DaskArrayLimits(cast(NumpyLimits, object()), 1, 1)
    for value in (0, -1, True, 2**63):
        with pytest.raises(ValueError):
            DaskArrayLimits(limits().numpy, value, 1)
    with pytest.raises(TypeError):
        dask_array_source_version(
            cast(da.Array, object()),
            schema=original,
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(TypeError):
        dask_array_source_version(
            source(),
            schema=cast(DaskArraySchema, object()),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(TypeError):
        read_dask_array_batches(
            source(),
            sha256_hex="0" * 64,
            schema=original,
            limits=cast(DaskArrayLimits, object()),
            worker_limits=worker(),
        )
    with pytest.raises(ValueError):
        read_dask_array_batches(
            source(),
            sha256_hex="bad",
            schema=original,
            limits=limits(),
            worker_limits=worker(),
        )


def test_invalid_chunks_shapes_dtypes_and_limits(local_worker):
    data = source()
    for changed, reason in [
        (replace(limits(), chunks=1), "PARTITION_LIMIT"),
        (replace(limits(), numpy=replace(limits().numpy, rows=2)), "SOURCE_LIMIT"),
        (replace(limits(), graph_bytes=1), "GRAPH_LIMIT"),
    ]:
        with pytest.raises(DaskReadError, match=reason):
            dask_array_source_version(
                data, schema=schema(), limits=changed, worker_limits=worker()
            )
    with pytest.raises(DaskReadError, match="SCHEMA_MISMATCH"):
        dask_array_source_version(
            data.rechunk((2, 1)),
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(DaskReadError, match="DTYPE_UNSUPPORTED"):
        dask_array_source_version(
            data.astype("float64"),
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    unknown = da.from_delayed(
        dask.delayed(lambda: np.array([1], dtype="<i8"))(), shape=(np.nan,), dtype="<i8"
    )
    with pytest.raises(DaskReadError, match="CHUNK_UNKNOWN"):
        dask_array_source_version(
            unknown,
            schema=DaskArraySchema(NumpySchema((0,), "little", 1)),
            limits=limits(),
            worker_limits=worker(),
        )


def test_rejects_wrong_chunk_size_and_stale_version(local_worker):
    task = dask.delayed(lambda: np.array([1, 2], dtype="<i8"))()
    data = da.from_delayed(task, shape=(3,), dtype="<i8")
    declared = DaskArraySchema(NumpySchema((0,), "little", 1))
    with pytest.raises(DaskReadError, match="SOURCE_CHANGED"):
        dask_array_source_version(
            data, schema=declared, limits=limits(), worker_limits=worker()
        )
    data = source()
    with pytest.raises(DaskReadError, match="SOURCE_VERSION_MISMATCH"):
        read_dask_array_batches(
            data,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


def test_noncanonical_boolean_is_rejected_by_worker(local_worker):
    raw = np.array([0, 2], dtype=np.uint8).view(np.bool_)
    data = da.from_array(raw, chunks=2)
    declared = DaskArraySchema(NumpySchema((0,), "not-applicable", 1, "bool"))
    with pytest.raises(DaskReadError, match="VALUE_INVALID"):
        dask_array_source_version(
            data, schema=declared, limits=limits(), worker_limits=worker()
        )


def test_adapter_validation_and_read(local_worker):
    data = source()
    configured = DaskArraySource("matrix", data, schema(), limits(), worker())
    version = dask_array_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    assert len(list(DaskArrayAdapter(configured).read(1, version, batch_size=1))) == 3
    with pytest.raises(ValueError):
        DaskArrayAdapter(cast(DaskArraySource, object()))
    with pytest.raises(ValueError):
        replace(configured, source_id="../invalid")
    with pytest.raises(ValueError):
        replace(configured, schema=cast(DaskArraySchema, object()))
    with pytest.raises(ValueError):
        replace(configured, worker_limits=cast(DaskWorkerLimits, object()))


def test_empty_array_and_stale_snapshot_are_explicit(tmp_path, local_worker):
    data = da.from_array(np.empty((0, 2), dtype=">i8"), chunks=(1, 2))
    version = dask_array_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    assert (
        read_dask_array_batches(
            data,
            sha256_hex=version,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
        == ()
    )
    store = LocalSnapshotStore(tmp_path / "store")
    snap = scan_source(
        DaskArraySource("matrix", source(), schema(), limits(), worker()),
        store,
        "0" * 64,
        retain="value",
    )
    assert snap.metadata.coverage == "UNAVAILABLE"
    assert snap.metadata.failures == ("1:DASK_SOURCE_VERSION_MISMATCH",)
    assert not snap.arrays["record_words"]
    assert load_capture(snap).retained(1) is None


@pytest.mark.parametrize("operation", ["version", "read"])
def test_array_change_between_observations_fails(monkeypatch, local_worker, operation):
    data = source()
    version = dask_array_source_version(
        data, schema=schema(), limits=limits(), worker_limits=worker()
    )
    original = dask_reader._observe
    calls = 0

    def changed(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        return replace(result, version="f" * 64) if calls == 2 else result

    monkeypatch.setattr(dask_reader, "_observe", changed)
    with pytest.raises(DaskReadError, match="SOURCE_CHANGED"):
        if operation == "version":
            dask_array_source_version(
                data, schema=schema(), limits=limits(), worker_limits=worker()
            )
        else:
            read_dask_array_batches(
                data,
                sha256_hex=version,
                schema=schema(),
                limits=limits(),
                worker_limits=worker(),
            )


def test_array_dtype_metadata_and_shape_are_rejected():
    meta = np.dtype(">i8", metadata={"unit": "private"})
    data = da.from_array(np.array([[1, 2]], dtype=meta), chunks=(1, 2))
    with pytest.raises(DaskReadError, match="DTYPE_UNSUPPORTED"):
        dask_array_source_version(
            data, schema=schema(), limits=limits(), worker_limits=worker()
        )
    vector = da.from_array(np.array([1], dtype=">i8"), chunks=1)
    with pytest.raises(DaskReadError, match="SCHEMA_MISMATCH"):
        dask_array_source_version(
            vector, schema=schema(), limits=limits(), worker_limits=worker()
        )
