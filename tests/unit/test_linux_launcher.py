from hashlib import sha256
from io import BytesIO
from pathlib import Path
import platform
import sys
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.execution._linux_launcher import run_linux_worker
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._record_protocol import FrameLimits, read_complete_frames
from pipewhy.formats._parquet_worker import WorkerRequest
from pipewhy.formats.parquet_schema import ParquetField, ParquetLimits, ParquetSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile

LINUX_X64 = sys.platform == "linux" and platform.machine() == "x86_64"


def staged(directory, *, version=None):
    table = pa.Table.from_pylist(
        [{"count": 5}, {"count": 9}],
        schema=pa.schema([pa.field("count", pa.int64(), nullable=False)]),
    )
    output = BytesIO()
    pq.write_table(table, output)
    content = output.getvalue()
    schema = ParquetSchema((ParquetField(1, "count", "int64"),))
    limits = ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 2, 1000, 100)
    frames = FrameLimits(4000, 10000)
    request = WorkerRequest(
        version or sha256(content).hexdigest(), schema, limits, frames, Profile.STRICT
    )
    (directory / "source.parquet").write_bytes(content)
    (directory / "request.json").write_bytes(request.to_bytes())
    return request


def launch(directory, *, timeout_ms=15000, executable=None):
    run_linux_worker(
        executable=executable or sys.executable,
        package_root=(Path(__file__).parents[2] / "src").resolve(),
        directory=directory,
        memory_bytes=1073741824,
        timeout_ms=timeout_ms,
        environment={"OPENBLAS_NUM_THREADS": "1"},
    )


def test_unsupported_platform_is_explicit(monkeypatch, tmp_path):
    monkeypatch.setattr(sys, "platform", "unsupported")
    with pytest.raises(WorkerLimitError, match="WORKER_PLATFORM_UNSUPPORTED"):
        launch(tmp_path)


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_guarded_worker_returns_complete_validated_frames(tmp_path):
    request = staged(tmp_path)
    launch(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as source:
        batches = read_complete_frames(
            source,
            schema=request.schema,
            limits=request.limits,
            frame_limits=request.frames,
            profile=request.profile,
        )
    assert (
        sum(
            len(batch_views(batch.words, batch.offsets, batch.lengths)[1])
            for batch in batches
        )
        == 2
    )


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_changed_source_identity_fails_without_completion(tmp_path):
    staged(tmp_path, version="0" * 64)
    with pytest.raises(WorkerLimitError, match="WORKER_FAILED"):
        launch(tmp_path)


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_timeout_and_unavailable_executable_fail_closed(tmp_path):
    staged(tmp_path)
    with pytest.raises(WorkerLimitError, match="WORKER_TIMEOUT"):
        launch(tmp_path, timeout_ms=1)
    with pytest.raises(WorkerLimitError, match="WORKER_LAUNCH_FAILED"):
        launch(tmp_path, executable=str(tmp_path / "missing"))


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_invalid_configuration_is_rejected(tmp_path):
    kwargs = dict(
        executable=sys.executable,
        package_root=tmp_path,
        directory=tmp_path,
        memory_bytes=1,
        timeout_ms=1,
        environment={},
    )
    for invalid in (
        {"executable": "relative"},
        {"package_root": Path("relative")},
        {"directory": Path("relative")},
        {"memory_bytes": True},
        {"timeout_ms": 0},
        {"environment": {"key": 3}},
        {"worker_kind": "untrusted.module"},
    ):
        with pytest.raises(ValueError):
            run_linux_worker(**cast(dict, kwargs | invalid))
