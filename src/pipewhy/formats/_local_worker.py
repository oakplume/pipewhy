"""Shared staging and supervised worker operations for file decoders."""

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import platform
import stat
import sys
from collections.abc import Generator

from pipewhy.execution._linux_launcher import run_linux_worker
from pipewhy.execution._windows_job import run_windows_worker
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._record_protocol import FrameLimits
from pipewhy.formats.source import SourceError, SourceOpener, open_verified_source

_WINDOWS_BOOTSTRAP = """import sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
if sys.argv[3] == "parquet":
    from pipewhy.formats._parquet_worker import execute_staged_worker
elif sys.argv[3] == "avro":
    from pipewhy.formats._avro_worker import execute_staged_worker
elif sys.argv[3] == "orc":
    from pipewhy.formats._orc_worker import execute_staged_worker
elif sys.argv[3] == "xml":
    from pipewhy.formats._xml_worker import execute_staged_worker
elif sys.argv[3] == "dask":
    from pipewhy.formats._dask_worker import execute_staged_worker
else:
    raise ValueError("Unsupported worker kind")
sys.exit(execute_staged_worker(Path(sys.argv[2])))
"""


@dataclass(frozen=True)
class LocalWorkerLimits:
    memory_bytes: int
    timeout_ms: int
    frame_bytes: int
    output_bytes: int

    def __post_init__(self) -> None:
        if (
            type(self.memory_bytes) is not int
            or not 1 <= self.memory_bytes <= 2**63 - 1
            or type(self.timeout_ms) is not int
            or not 1 <= self.timeout_ms < 2**32 - 1
        ):
            raise ValueError("Invalid worker resource limits")
        FrameLimits(self.frame_bytes, self.output_bytes)


def worker_environment() -> dict[str, str]:
    result = {
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
        "ARROW_IO_THREADS": "1",
    }
    if sys.platform == "win32":
        for key in ("SystemRoot", "TEMP", "TMP"):
            if key in os.environ:
                result[key] = os.environ[key]
    return result


def worker_failure(directory: Path, allowed: frozenset[str]) -> str | None:
    path = directory / "failure.code"
    try:
        status = path.lstat()
        if not stat.S_ISREG(status.st_mode) or status.st_size > 64:
            return None
        with path.open("rb") as stream:
            raw = stream.read(65)
        if len(raw) > 64:
            return None
        value = raw.decode("ascii")
    except OSError, UnicodeError:
        return None
    return value if value in allowed else None


def launch_worker(directory: Path, limits: LocalWorkerLimits, *, kind: str) -> None:
    if kind not in ("parquet", "avro", "orc", "xml", "dask"):
        raise ValueError("Unsupported worker kind")
    package_root = Path(__file__).resolve().parents[2]
    environment = worker_environment()
    if sys.platform == "win32":
        arguments = [
            sys.executable,
            "-I",
            "-c",
            _WINDOWS_BOOTSTRAP,
            str(package_root),
            str(directory),
            kind,
        ]
        run_windows_worker(
            arguments,
            memory_bytes=limits.memory_bytes,
            timeout_ms=limits.timeout_ms,
            environment=environment,
        )
    elif sys.platform == "linux" and platform.machine() == "x86_64":
        run_linux_worker(
            executable=sys.executable,
            package_root=package_root,
            directory=directory,
            memory_bytes=limits.memory_bytes,
            timeout_ms=limits.timeout_ms,
            environment=environment,
            worker_kind=kind,
        )
    else:
        raise WorkerLimitError("WORKER_PLATFORM_UNSUPPORTED")


@contextmanager
def staged_source(
    source: Path | SourceOpener, destination: Path, *, sha256_hex: str, byte_limit: int
) -> Generator[None]:
    with open_verified_source(
        source, sha256_hex=sha256_hex, byte_limit=byte_limit
    ) as stream:
        checksum = sha256()
        total = 0
        with destination.open("xb") as staged:
            while chunk := stream.read(65536):
                total += len(chunk)
                if total > byte_limit:
                    raise SourceError("SOURCE_LIMIT", "Source exceeds its byte limit")
                checksum.update(chunk)
                if staged.write(chunk) != len(chunk):
                    raise OSError("Source staging was incomplete")
        if checksum.hexdigest() != sha256_hex:
            raise SourceError(
                "SOURCE_VERSION_MISMATCH", "Source content does not match its version"
            )
        yield
