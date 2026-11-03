"""Read a verified Parquet source in a bounded local worker."""

from importlib.util import find_spec
from pathlib import Path
import stat
from tempfile import TemporaryDirectory

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._local_worker import (
    LocalWorkerLimits as ParquetWorkerLimits,
    launch_worker,
    staged_source,
    worker_failure,
)
from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._parquet_worker import WorkerRequest
from pipewhy.formats.parquet_schema import ParquetLimits, ParquetSchema
from pipewhy.formats.source import SourceError, SourceOpener
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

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


def _worker_failure(directory: Path) -> str | None:
    return worker_failure(directory, _WORKER_FAILURES)


def _launch(directory: Path, worker_limits: ParquetWorkerLimits) -> None:
    launch_worker(directory, worker_limits, kind="parquet")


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
            with staged_source(
                path,
                directory / "source.parquet",
                sha256_hex=sha256_hex,
                byte_limit=limits.source_bytes,
            ):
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
