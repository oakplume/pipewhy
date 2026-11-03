"""Start a guarded local decoder in a fresh Linux process."""

import os
from pathlib import Path
import platform
import subprocess
import sys
from threading import get_native_id

from pipewhy.execution._worker_errors import WorkerLimitError

_BOOTSTRAP = """import sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import prepare_linux_worker
prepare_linux_worker(memory_bytes=int(sys.argv[2]),parent_pid=int(sys.argv[3]),parent_tid=int(sys.argv[4]))
if sys.argv[6] == "parquet":
    from pipewhy.formats._parquet_worker import execute_staged_worker
elif sys.argv[6] == "avro":
    from pipewhy.formats._avro_worker import execute_staged_worker
elif sys.argv[6] == "orc":
    from pipewhy.formats._orc_worker import execute_staged_worker
elif sys.argv[6] == "xml":
    from pipewhy.formats._xml_worker import execute_staged_worker
elif sys.argv[6] == "dask":
    from pipewhy.formats._dask_worker import execute_staged_worker
else:
    raise ValueError("Unsupported worker kind")
sys.exit(execute_staged_worker(Path(sys.argv[5])))
"""


def run_linux_worker(
    *,
    executable: str,
    package_root: Path,
    directory: Path,
    memory_bytes: int,
    timeout_ms: int,
    environment: dict[str, str],
    worker_kind: str = "parquet",
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        raise WorkerLimitError("WORKER_PLATFORM_UNSUPPORTED")
    if (
        type(executable) is not str
        or not Path(executable).is_absolute()
        or not isinstance(package_root, Path)
        or not package_root.is_absolute()
        or not isinstance(directory, Path)
        or not directory.is_absolute()
        or type(memory_bytes) is not int
        or not 1 <= memory_bytes <= 2**63 - 1
        or type(timeout_ms) is not int
        or not 1 <= timeout_ms < 2**32 - 1
        or type(environment) is not dict
        or type(worker_kind) is not str
        or worker_kind not in ("parquet", "avro", "orc", "xml", "dask")
        or any(
            type(key) is not str or type(value) is not str
            for key, value in environment.items()
        )
    ):
        raise ValueError("Invalid Linux worker configuration")
    arguments = [
        executable,
        "-I",
        "-c",
        _BOOTSTRAP,
        str(package_root),
        str(memory_bytes),
        str(os.getpid()),
        str(get_native_id()),
        str(directory),
        worker_kind,
    ]
    try:
        process = subprocess.Popen(
            arguments,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=environment,
            close_fds=True,
            start_new_session=True,
        )
    except OSError:
        raise WorkerLimitError("WORKER_LAUNCH_FAILED") from None
    try:
        try:
            status = process.wait(timeout=timeout_ms / 1000)
        except subprocess.TimeoutExpired:
            raise WorkerLimitError("WORKER_TIMEOUT") from None
        if status != 0:
            raise WorkerLimitError("WORKER_FAILED")
    finally:
        if process.poll() is None:
            process.kill()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            raise WorkerLimitError("WORKER_CLEANUP_FAILED") from None
