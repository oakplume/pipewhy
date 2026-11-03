"""Read a verified Parquet source in a bounded local worker."""

from dataclasses import dataclass
from hashlib import sha256
from importlib.util import find_spec
import os
from pathlib import Path
import platform
import stat
import sys
from tempfile import TemporaryDirectory

from pipewhy.execution._linux_launcher import run_linux_worker
from pipewhy.execution._windows_job import run_windows_worker
from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._parquet_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._parquet_worker import WorkerRequest
from pipewhy.formats.parquet_schema import ParquetLimits, ParquetSchema
from pipewhy.formats.source import SourceError, SourceOpener, open_verified_source
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

_WINDOWS_BOOTSTRAP = """import sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from pipewhy.formats._parquet_worker import execute_staged_worker
sys.exit(execute_staged_worker(Path(sys.argv[2])))
"""

_WORKER_FAILURES = frozenset(
    {
        "PARQUET_CAPABILITY_UNAVAILABLE",
        "PARQUET_FIELD_LIMIT",
        "PARQUET_FOOTER_LIMIT",
        "PARQUET_INPUT_INVALID",
        "PARQUET_INVALID_FOOTER",
        "PARQUET_INVALID_HEADER",
        "PARQUET_INVALID_SCHEMA",
        "PARQUET_MISSING_FIELD",
        "PARQUET_NESTED_UNSUPPORTED",
        "PARQUET_RECORD_COUNT_LIMIT",
        "PARQUET_RECORD_COUNT_MISMATCH",
        "PARQUET_RECORD_WORD_LIMIT",
        "PARQUET_ROW_GROUP_LIMIT",
        "PARQUET_SCHEMA_MISMATCH",
        "PARQUET_SOURCE_LIMIT",
        "PARQUET_UNEXPECTED_NULL",
        "PARQUET_SOURCE_CHANGED",
        "PARQUET_SOURCE_CLOSED",
        "PARQUET_SOURCE_INVALID_CONFIGURATION",
        "PARQUET_SOURCE_UNSUPPORTED",
        "PARQUET_SOURCE_VERSION_MISMATCH",
        "PARQUET_WORKER_OUTPUT_LIMIT",
        "PARQUET_WORKER_INPUT_INVALID",
    }
)


class ParquetReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class ParquetWorkerLimits:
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
            raise ValueError("Invalid Parquet worker resource limits")
        FrameLimits(self.frame_bytes, self.output_bytes)


def _environment() -> dict[str, str]:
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


def _worker_failure(directory: Path) -> str | None:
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
    return value if value in _WORKER_FAILURES else None


def _launch(directory: Path, worker_limits: ParquetWorkerLimits) -> None:
    package_root = Path(__file__).resolve().parents[2]
    environment = _environment()
    if sys.platform == "win32":
        arguments = [
            sys.executable,
            "-I",
            "-c",
            _WINDOWS_BOOTSTRAP,
            str(package_root),
            str(directory),
        ]
        run_windows_worker(
            arguments,
            memory_bytes=worker_limits.memory_bytes,
            timeout_ms=worker_limits.timeout_ms,
            environment=environment,
        )
    elif sys.platform == "linux" and platform.machine() == "x86_64":
        run_linux_worker(
            executable=sys.executable,
            package_root=package_root,
            directory=directory,
            memory_bytes=worker_limits.memory_bytes,
            timeout_ms=worker_limits.timeout_ms,
            environment=environment,
        )
    else:
        raise WorkerLimitError("WORKER_PLATFORM_UNSUPPORTED")


def read_parquet_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: ParquetSchema,
    limits: ParquetLimits,
    worker_limits: ParquetWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    """Return batches only after source, worker, and result verification succeed."""
    if (
        (not isinstance(path, Path) and not callable(path))
        or type(schema) is not ParquetSchema
        or type(limits) is not ParquetLimits
        or type(worker_limits) is not ParquetWorkerLimits
    ):
        raise TypeError(
            "Parquet reader requires a verified source and explicit schema and limits"
        )
    if find_spec("pyarrow") is None:
        raise ParquetReadError("PARQUET_CAPABILITY_UNAVAILABLE")
    selected = Profile(profile)
    frames = FrameLimits(worker_limits.frame_bytes, worker_limits.output_bytes)
    request = WorkerRequest(sha256_hex, schema, limits, frames, selected)
    payload = request.to_bytes()
    try:
        with TemporaryDirectory(prefix="pipewhy-parquet-") as temporary:
            directory = Path(temporary)
            with open_verified_source(
                path, sha256_hex=sha256_hex, byte_limit=limits.source_bytes
            ) as source:
                checksum = sha256()
                total = 0
                with (directory / "source.parquet").open("xb") as staged:
                    while chunk := source.read(65536):
                        total += len(chunk)
                        if total > limits.source_bytes:
                            raise SourceError(
                                "SOURCE_LIMIT", "Parquet source exceeds the byte limit"
                            )
                        checksum.update(chunk)
                        if staged.write(chunk) != len(chunk):
                            raise OSError("Parquet source staging was incomplete")
                if checksum.hexdigest() != sha256_hex:
                    raise SourceError(
                        "SOURCE_VERSION_MISMATCH",
                        "Parquet source content does not match its version",
                    )
                (directory / "request.json").write_bytes(payload)
                try:
                    _launch(directory, worker_limits)
                except WorkerLimitError as error:
                    reason = (
                        _worker_failure(directory)
                        if error.reason == "WORKER_FAILED"
                        else None
                    )
                    raise ParquetReadError(
                        reason or "PARQUET_" + error.reason
                    ) from None
            output = directory / "frames.bin"
            status = output.lstat()
            if not stat.S_ISREG(status.st_mode) or status.st_size > frames.total_bytes:
                raise FrameError("Invalid Parquet worker output file")
            with output.open("rb") as result:
                return read_complete_frames(
                    result,
                    schema=schema,
                    limits=limits,
                    frame_limits=frames,
                    profile=selected,
                )
    except SourceError as error:
        raise ParquetReadError("PARQUET_" + error.reason) from None
    except FrameError:
        raise ParquetReadError("PARQUET_WORKER_OUTPUT_INVALID") from None
    except OSError:
        raise ParquetReadError("PARQUET_IO_FAILED") from None
