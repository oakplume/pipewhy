"""Read a verified Orc source in a bounded local worker."""

from importlib.util import find_spec
from pathlib import Path
import stat
from tempfile import TemporaryDirectory

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._local_worker import (
    LocalWorkerLimits as OrcWorkerLimits,
    launch_worker,
    staged_source,
    worker_failure,
)
from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._orc_worker import WorkerRequest
from pipewhy.formats.orc_schema import OrcLimits, OrcSchema
from pipewhy.formats.source import SourceError, SourceOpener
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

_WORKER_FAILURES = frozenset(
    {
        "ORC_CAPABILITY_UNAVAILABLE",
        "ORC_FIELD_LIMIT",
        "ORC_INPUT_INVALID",
        "ORC_INVALID_METADATA",
        "ORC_INVALID_SCHEMA",
        "ORC_MISSING_FIELD",
        "ORC_NESTED_UNSUPPORTED",
        "ORC_RECORD_COUNT_LIMIT",
        "ORC_RECORD_COUNT_MISMATCH",
        "ORC_RECORD_WORD_LIMIT",
        "ORC_STRIPE_RECORD_LIMIT",
        "ORC_SCHEMA_MISMATCH",
        "ORC_UNEXPECTED_NULL",
        "ORC_SOURCE_LIMIT",
        "ORC_SOURCE_CHANGED",
        "ORC_SOURCE_CLOSED",
        "ORC_SOURCE_INVALID_CONFIGURATION",
        "ORC_SOURCE_UNSUPPORTED",
        "ORC_SOURCE_VERSION_MISMATCH",
        "ORC_WORKER_OUTPUT_LIMIT",
        "ORC_WORKER_INPUT_INVALID",
    }
)


class OrcReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def _worker_failure(directory: Path) -> str | None:
    return worker_failure(directory, _WORKER_FAILURES)


def _launch(directory: Path, worker_limits: OrcWorkerLimits) -> None:
    launch_worker(directory, worker_limits, kind="orc")


def read_orc_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: OrcSchema,
    limits: OrcLimits,
    worker_limits: OrcWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    """Return batches only after source, worker, and result verification succeed."""
    if (
        (not isinstance(path, Path) and not callable(path))
        or type(schema) is not OrcSchema
        or type(limits) is not OrcLimits
        or type(worker_limits) is not OrcWorkerLimits
    ):
        raise TypeError(
            "Orc reader requires a verified source and explicit schema and limits"
        )
    if find_spec("pyarrow") is None:
        raise OrcReadError("ORC_CAPABILITY_UNAVAILABLE")
    selected = Profile(profile)
    frames = FrameLimits(worker_limits.frame_bytes, worker_limits.output_bytes)
    request = WorkerRequest(sha256_hex, schema, limits, frames, selected)
    payload = request.to_bytes()
    try:
        with TemporaryDirectory(prefix="pipewhy-orc-") as temporary:
            directory = Path(temporary)
            with staged_source(
                path,
                directory / "source.orc",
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
                    raise OrcReadError(reason or "ORC_" + error.reason) from None
            output = directory / "frames.bin"
            status = output.lstat()
            if not stat.S_ISREG(status.st_mode) or status.st_size > frames.total_bytes:
                raise FrameError("Invalid Orc worker output file")
            with output.open("rb") as result:
                return read_complete_frames(
                    result,
                    schema=schema,
                    limits=limits,
                    frame_limits=frames,
                    profile=selected,
                )
    except SourceError as error:
        raise OrcReadError("ORC_" + error.reason) from None
    except FrameError:
        raise OrcReadError("ORC_WORKER_OUTPUT_INVALID") from None
    except OSError:
        raise OrcReadError("ORC_IO_FAILED") from None
