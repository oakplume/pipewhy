"""Read a verified Xml source in a bounded local worker."""

from pathlib import Path
import stat
from tempfile import TemporaryDirectory

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._local_worker import (
    LocalWorkerLimits as XmlWorkerLimits,
    launch_worker,
    staged_source,
    worker_failure,
)
from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._xml_worker import WorkerRequest
from pipewhy.formats.xml_schema import XmlLimits, XmlSchema
from pipewhy.formats.source import SourceError, SourceOpener
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

_WORKER_FAILURES = frozenset(
    {
        "XML_PARSER_UNSUPPORTED",
        "XML_SOURCE_LIMIT",
        "XML_TOKEN_LIMIT",
        "XML_RECORD_LIMIT",
        "XML_FIELD_LIMIT",
        "XML_DEPTH_LIMIT",
        "XML_RECORD_COUNT_LIMIT",
        "XML_RECORD_WORD_LIMIT",
        "XML_ROOT_MISMATCH",
        "XML_RECORD_MISMATCH",
        "XML_UNKNOWN_FIELD",
        "XML_DUPLICATE_FIELD",
        "XML_NESTED_UNSUPPORTED",
        "XML_MIXED_CONTENT",
        "XML_INVALID_STRUCTURE",
        "XML_MISSING_FIELD",
        "XML_INVALID_VALUE",
        "XML_ENCODING_UNSUPPORTED",
        "XML_UNSUPPORTED_MARKUP",
        "XML_MALFORMED_INPUT",
        "XML_SOURCE_CHANGED",
        "XML_SOURCE_CLOSED",
        "XML_SOURCE_INVALID_CONFIGURATION",
        "XML_SOURCE_UNSUPPORTED",
        "XML_SOURCE_VERSION_MISMATCH",
        "XML_WORKER_OUTPUT_LIMIT",
        "XML_WORKER_INPUT_INVALID",
    }
)


class XmlReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def _worker_failure(directory: Path) -> str | None:
    return worker_failure(directory, _WORKER_FAILURES)


def _launch(directory: Path, worker_limits: XmlWorkerLimits) -> None:
    launch_worker(directory, worker_limits, kind="xml")


def read_xml_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: XmlSchema,
    limits: XmlLimits,
    worker_limits: XmlWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    """Return batches only after source, worker, and result verification succeed."""
    if (
        (not isinstance(path, Path) and not callable(path))
        or type(schema) is not XmlSchema
        or type(limits) is not XmlLimits
        or type(worker_limits) is not XmlWorkerLimits
    ):
        raise TypeError(
            "Xml reader requires a verified source and explicit schema and limits"
        )
    selected = Profile(profile)
    frames = FrameLimits(worker_limits.frame_bytes, worker_limits.output_bytes)
    request = WorkerRequest(sha256_hex, schema, limits, frames, selected)
    payload = request.to_bytes()
    try:
        with TemporaryDirectory(prefix="pipewhy-xml-") as temporary:
            directory = Path(temporary)
            with staged_source(
                path,
                directory / "source.xml",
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
                    raise XmlReadError(reason or "XML_" + error.reason) from None
            output = directory / "frames.bin"
            status = output.lstat()
            if not stat.S_ISREG(status.st_mode) or status.st_size > frames.total_bytes:
                raise FrameError("Invalid Xml worker output file")
            with output.open("rb") as result:
                return read_complete_frames(
                    result,
                    schema=schema,
                    limits=limits,
                    frame_limits=frames,
                    profile=selected,
                )
    except SourceError as error:
        raise XmlReadError("XML_" + error.reason) from None
    except FrameError:
        raise XmlReadError("XML_WORKER_OUTPUT_INVALID") from None
    except OSError:
        raise XmlReadError("XML_IO_FAILED") from None
