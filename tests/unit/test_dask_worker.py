from dataclasses import replace
import pickle

import cloudpickle
import dask
import pandas as pd
import pytest

from pipewhy.formats._dask_worker import WorkerRequest, execute_staged_worker
from pipewhy.formats._record_protocol import FrameLimits
from pipewhy.formats.pandas_schema import PandasField, PandasLimits, PandasSchema
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.normalize.profiles import Profile


def request():
    return WorkerRequest(
        PandasSchema((PandasField(0, "text", "string-python", True),)),
        PandasLimits(10, 2, 1000, 10000, 10, 1000),
        FrameLimits(4000, 10000),
        Profile.STRICT,
    )


def stage(directory, task, config=None):
    (directory / "request.json").write_bytes((config or request()).to_bytes())
    with (directory / "graph.bin").open("wb") as stream:
        cloudpickle.dump(task, stream)


def fail_task():
    raise RuntimeError("private details")


def test_request_roundtrip_and_invalid_payloads():
    assert WorkerRequest.from_bytes(request().to_bytes()) == request()
    for payload in (
        b"{}",
        b'{"schema":{},"limits":[],"frames":[],"profile":"strict-v1"}',
    ):
        with pytest.raises(ValueError):
            WorkerRequest.from_bytes(payload)


def test_worker_rejects_invalid_request(tmp_path):
    (tmp_path / "request.json").write_bytes(b"{}")
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "DASK_WORKER_INPUT_INVALID"


def test_worker_rejects_invalid_graph(tmp_path):
    (tmp_path / "request.json").write_bytes(request().to_bytes())
    (tmp_path / "graph.bin").write_bytes(pickle.dumps(123))
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "DASK_WORKER_INPUT_INVALID"


def test_worker_sanitizes_task_exception(tmp_path):
    stage(tmp_path, dask.delayed(fail_task)())
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "DASK_TASK_FAILED"
    assert "private" not in (tmp_path / "failure.code").read_text()


def test_worker_enforces_output_frame_limit(tmp_path):
    frame = pd.DataFrame(
        {
            "text": pd.array(
                ["x" * 100], dtype=pd.StringDtype(storage="python", na_value=pd.NA)
            )
        }
    )
    stage(
        tmp_path, dask.delayed(frame), replace(request(), frames=FrameLimits(65, 10000))
    )
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "DASK_WORKER_OUTPUT_LIMIT"


def test_worker_reports_input_dtype_failure(tmp_path):
    frame = pd.DataFrame({"text": [1]})
    stage(tmp_path, dask.delayed(frame))
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "DASK_DTYPE_UNSUPPORTED"


def test_array_worker_request_roundtrip_and_contract():
    value = WorkerRequest(
        NumpySchema((0,), "little", 1),
        NumpyLimits(10, 2, 10000, 10, 1000),
        FrameLimits(4000, 10000),
        Profile.STRICT,
    )
    assert WorkerRequest.from_bytes(value.to_bytes()) == value
    with pytest.raises(ValueError, match="disagree"):
        replace(value, limits=request().limits).to_bytes()
