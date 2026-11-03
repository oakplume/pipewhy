"""Read a verified Avro container in a bounded local worker."""

from importlib.util import find_spec
from pathlib import Path
import stat
from tempfile import TemporaryDirectory

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._avro_worker import WorkerRequest
from pipewhy.formats._local_worker import LocalWorkerLimits as AvroWorkerLimits
from pipewhy.formats._local_worker import launch_worker, staged_source, worker_failure
from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats.avro_schema import AvroLimits, AvroSchema
from pipewhy.formats.source import SourceError, SourceOpener
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

_WORKER_FAILURES = frozenset(
    {
        "AVRO_INPUT_INVALID",
        "AVRO_METADATA_LIMIT",
        "AVRO_METADATA_DUPLICATE",
        "AVRO_METADATA_UNSUPPORTED",
        "AVRO_INVALID_HEADER",
        "AVRO_SCHEMA_MISSING",
        "AVRO_SCHEMA_LIMIT",
        "AVRO_SCHEMA_MISMATCH",
        "AVRO_SCHEMA_DEPTH_LIMIT",
        "AVRO_FIELD_COUNT_LIMIT",
        "AVRO_CODEC_UNSUPPORTED",
        "AVRO_SOURCE_LIMIT",
        "AVRO_RECORD_LIMIT",
        "AVRO_COMPRESSED_BLOCK_LIMIT",
        "AVRO_DECOMPRESSED_BLOCK_LIMIT",
        "AVRO_SYNC_MISMATCH",
        "AVRO_FIELD_LIMIT",
        "AVRO_RECORD_WORD_LIMIT",
        "AVRO_BLOCK_TRAILING_DATA",
        "AVRO_SOURCE_CHANGED",
        "AVRO_SOURCE_CLOSED",
        "AVRO_SOURCE_INVALID_CONFIGURATION",
        "AVRO_SOURCE_UNSUPPORTED",
        "AVRO_SOURCE_VERSION_MISMATCH",
        "AVRO_WORKER_OUTPUT_LIMIT",
        "AVRO_WORKER_INPUT_INVALID",
    }
)


class AvroReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def _launch(directory: Path, limits: AvroWorkerLimits) -> None:
    launch_worker(directory, limits, kind="avro")


def read_avro_batches(
    source: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: AvroSchema,
    limits: AvroLimits,
    worker_limits: AvroWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    """Return batches after source, worker, framing and cleanup checks succeed."""
    if (
        (not isinstance(source, Path) and not callable(source))
        or type(schema) is not AvroSchema
        or type(limits) is not AvroLimits
        or type(worker_limits) is not AvroWorkerLimits
    ):
        raise TypeError(
            "Avro reader requires a verified source and explicit schema and limits"
        )
    if find_spec("avro") is None:
        raise AvroReadError("AVRO_CAPABILITY_UNAVAILABLE")
    selected = Profile(profile)
    frames = FrameLimits(worker_limits.frame_bytes, worker_limits.output_bytes)
    request = WorkerRequest(sha256_hex, schema, limits, frames, selected)
    payload = request.to_bytes()
    try:
        with TemporaryDirectory(prefix="pipewhy-avro-") as temporary:
            directory = Path(temporary)
            with staged_source(
                source,
                directory / "source.avro",
                sha256_hex=sha256_hex,
                byte_limit=limits.source_bytes,
            ):
                (directory / "request.json").write_bytes(payload)
                try:
                    _launch(directory, worker_limits)
                except WorkerLimitError as error:
                    reason = (
                        worker_failure(directory, _WORKER_FAILURES)
                        if error.reason == "WORKER_FAILED"
                        else None
                    )
                    raise AvroReadError(reason or "AVRO_" + error.reason) from None
            output = directory / "frames.bin"
            status = output.lstat()
            if not stat.S_ISREG(status.st_mode) or status.st_size > frames.total_bytes:
                raise FrameError("Invalid Avro worker output file")
            with output.open("rb") as result:
                return read_complete_frames(
                    result,
                    schema=schema,
                    limits=limits,
                    frame_limits=frames,
                    profile=selected,
                )
    except SourceError as error:
        raise AvroReadError("AVRO_" + error.reason) from None
    except FrameError:
        raise AvroReadError("AVRO_WORKER_OUTPUT_INVALID") from None
    except OSError:
        raise AvroReadError("AVRO_IO_FAILED") from None
