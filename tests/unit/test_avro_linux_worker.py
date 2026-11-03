from pathlib import Path
import platform
import sys

import pytest

from pipewhy.execution._linux_launcher import run_linux_worker
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._record_protocol import read_complete_frames
from pipewhy.normalize.batches import batch_views
from tests.unit.test_avro_container import make_file
from tests.unit.test_avro_worker import staged

LINUX_X64 = sys.platform == "linux" and platform.machine() == "x86_64"


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_avro_worker_runs_under_linux_supervision(tmp_path):
    request = staged(tmp_path, make_file(tmp_path))
    run_linux_worker(
        executable=sys.executable,
        package_root=(Path(__file__).parents[2] / "src").resolve(),
        directory=tmp_path,
        memory_bytes=1073741824,
        timeout_ms=15000,
        environment={},
        worker_kind="avro",
    )
    with (tmp_path / "frames.bin").open("rb") as stream:
        batches = read_complete_frames(
            stream,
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
def test_linux_supervisor_rejects_untrusted_worker_kind(tmp_path):
    with pytest.raises(ValueError, match="configuration"):
        run_linux_worker(
            executable=sys.executable,
            package_root=tmp_path,
            directory=tmp_path,
            memory_bytes=1024,
            timeout_ms=1,
            environment={},
            worker_kind="untrusted.module",
        )


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_avro_worker_wrong_source_version_fails_closed(tmp_path):
    staged(tmp_path, make_file(tmp_path), version="0" * 64)
    with pytest.raises(WorkerLimitError, match="WORKER_FAILED"):
        run_linux_worker(
            executable=sys.executable,
            package_root=(Path(__file__).parents[2] / "src").resolve(),
            directory=tmp_path,
            memory_bytes=1073741824,
            timeout_ms=15000,
            environment={},
            worker_kind="avro",
        )
