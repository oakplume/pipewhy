"""Read trusted local Dask DataFrames in supervised partition workers."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
import stat
from struct import pack
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, BinaryIO, cast

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats._dask_worker import WorkerRequest
from pipewhy.formats._local_worker import (
    LocalWorkerLimits as DaskWorkerLimits,
    launch_worker,
    worker_failure,
)
from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats.dask_schema import (
    DaskArrayLimits,
    DaskArraySchema,
    DaskLimits,
    DaskSchema,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import _fields, decode_json

if TYPE_CHECKING:
    import dask.dataframe as dd
    import dask.array as da
    from dask.array.core import Array as DaskArray


class DaskReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


_WORKER_FAILURES = frozenset(
    {
        "DASK_SOURCE_LIMIT",
        "DASK_STAGING_LIMIT",
        "DASK_FIELD_LIMIT",
        "DASK_RECORD_WORD_LIMIT",
        "DASK_SCHEMA_MISMATCH",
        "DASK_DTYPE_UNSUPPORTED",
        "DASK_NULL_NOT_ALLOWED",
        "DASK_VALUE_INVALID",
        "DASK_INVALID_COLUMNS",
        "DASK_SOURCE_CHANGED",
        "DASK_CAPABILITY_UNAVAILABLE",
        "DASK_WORKER_OUTPUT_LIMIT",
        "DASK_WORKER_INPUT_INVALID",
        "DASK_TASK_FAILED",
    }
)


class _BoundedWriter:
    def __init__(self, stream: BinaryIO, limit: int):
        self.stream = stream
        self.limit = limit
        self.size = 0

    def write(self, data: bytes) -> int:
        if self.size + len(data) > self.limit:
            raise DaskReadError("DASK_GRAPH_LIMIT")
        written = self.stream.write(data)
        if written != len(data):
            raise OSError("Dask graph staging was incomplete")
        self.size += written
        return written


@dataclass(frozen=True)
class _Observation:
    version: str
    batches: tuple[RecordBatch, ...]


def _read_result(path: Path) -> tuple[str, int]:
    status = path.lstat()
    if not stat.S_ISREG(status.st_mode) or status.st_size > 1024:
        raise DaskReadError("DASK_WORKER_OUTPUT_INVALID")
    with path.open("rb") as stream:
        document = decode_json(stream.read(1025))
    _fields(document, {"version", "rows"}, "Dask worker result")
    version, rows = document["version"], document["rows"]
    if (
        type(version) is not str
        or len(version) != 64
        or any(character not in "0123456789abcdef" for character in version)
        or type(rows) is not int
        or rows < 0
    ):
        raise DaskReadError("DASK_WORKER_OUTPUT_INVALID")
    return version, rows


def _observe(
    frame: "dd.DataFrame | da.Array",
    schema: DaskSchema | DaskArraySchema,
    limits: DaskLimits | DaskArrayLimits,
    worker_limits: DaskWorkerLimits,
    profile: Profile,
    *,
    retain: bool,
) -> _Observation:
    try:
        import cloudpickle
        import dask.dataframe as dd
        import dask.array as da
        import numpy as np
    except ImportError:
        raise DaskReadError("DASK_CAPABILITY_UNAVAILABLE") from None
    array_source = isinstance(schema, DaskArraySchema)
    if array_source:
        if type(frame) is not da.Array or not isinstance(limits, DaskArrayLimits):
            raise TypeError("Dask Array reader requires an exact Dask Array")
        data_array = cast("DaskArray", frame)
        try:
            shape, chunks, dtype = data_array.shape, data_array.chunks, data_array.dtype
            if len(shape) != schema.numpy_schema.dimensions:
                raise DaskReadError("DASK_SCHEMA_MISMATCH")
            if any(type(size) is not int or size < 0 for size in shape):
                raise DaskReadError("DASK_CHUNK_UNKNOWN")
            if any(
                type(size) is not int or size < 0 for axis in chunks for size in axis
            ):
                raise DaskReadError("DASK_CHUNK_UNKNOWN")
            if len(shape) == 2 and (
                shape[1] != len(schema.numpy_schema.field_ids)
                or len(chunks[1]) != 1
                or chunks[1][0] != shape[1]
            ):
                raise DaskReadError("DASK_SCHEMA_MISMATCH")
            if sum(chunks[0]) != shape[0]:
                raise DaskReadError("DASK_SCHEMA_MISMATCH")
            codes = {"int64": "i8", "uint64": "u8", "float64": "f8", "bool": "?"}
            order = schema.numpy_schema.byte_order
            prefix = "<" if order == "little" else ">" if order == "big" else "|"
            if (
                dtype != np.dtype(prefix + codes[schema.numpy_schema.dtype])
                or dtype.metadata is not None
            ):
                raise DaskReadError("DASK_DTYPE_UNSUPPORTED")
            if (
                shape[0] > limits.numpy.rows
                or len(schema.numpy_schema.field_ids) > limits.numpy.columns
            ):
                raise DaskReadError("DASK_SOURCE_LIMIT")
            count = len(chunks[0])
            if not 1 <= count <= limits.chunks:
                raise DaskReadError("DASK_PARTITION_LIMIT")
            delayed = data_array.to_delayed(optimize_graph=False)
            partitions = list(delayed.reshape(-1))
            metadata = (shape, chunks, dtype)
            expected_rows = chunks[0]
        except DaskReadError:
            raise
        except Exception:
            raise DaskReadError("DASK_GRAPH_INVALID") from None
        record_schema, record_limits = schema.numpy_schema, limits.numpy
        domain = b"pipewhy.dask-array-source.v1\0"
    else:
        if type(frame) is not dd.DataFrame or not isinstance(limits, DaskLimits):
            raise TypeError("Dask reader requires an exact Dask DataFrame")
        dataframe = frame
        try:
            count = dataframe.npartitions
            names = list(dataframe.columns)
        except Exception:
            raise DaskReadError("DASK_GRAPH_INVALID") from None
        if type(count) is not int or not 1 <= count <= limits.partitions:
            raise DaskReadError("DASK_PARTITION_LIMIT")
        if names != [field.name for field in schema.pandas_schema.fields]:
            raise DaskReadError("DASK_SCHEMA_MISMATCH")
        if len(names) > limits.pandas.columns:
            raise DaskReadError("DASK_SOURCE_LIMIT")
        try:
            partitions = dataframe.to_delayed(optimize_graph=False)
        except Exception:
            raise DaskReadError("DASK_GRAPH_INVALID") from None
        metadata = (count, names)
        expected_rows = None
        record_schema, record_limits = schema.pandas_schema, limits.pandas
        domain = b"pipewhy.dask-source.v1\0"
    if len(partitions) != count:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    digest = sha256(domain + bytes.fromhex(schema.identity) + pack(">Q", count))
    request = WorkerRequest(
        record_schema,
        record_limits,
        FrameLimits(worker_limits.frame_bytes, worker_limits.output_bytes),
        profile,
    )
    request_payload = request.to_bytes()
    if len(request_payload) > 65536:
        raise DaskReadError("DASK_SCHEMA_LIMIT")
    batches = []
    total_rows = 0
    staged_bytes = 0
    graph_bytes = 0
    output_bytes = 0
    for position, partition in enumerate(partitions):
        try:
            with TemporaryDirectory(prefix="pipewhy-dask-") as temporary:
                directory = Path(temporary)
                with (directory / "graph.bin").open("xb") as stream:
                    writer = _BoundedWriter(stream, limits.graph_bytes - graph_bytes)
                    try:
                        cloudpickle.dump(partition, writer)
                    except DaskReadError:
                        raise
                    except Exception:
                        raise DaskReadError("DASK_GRAPH_INVALID") from None
                    graph_bytes += writer.size
                (directory / "request.json").write_bytes(request_payload)
                try:
                    launch_worker(directory, worker_limits, kind="dask")
                except WorkerLimitError as error:
                    reason = worker_failure(directory, _WORKER_FAILURES)
                    raise DaskReadError(reason or "DASK_" + str(error)) from None
                version, rows = _read_result(directory / "result.json")
                path = directory / "frames.bin"
                status = path.lstat()
                if not stat.S_ISREG(status.st_mode):
                    raise DaskReadError("DASK_WORKER_OUTPUT_INVALID")
                output_bytes += status.st_size
                if output_bytes > worker_limits.output_bytes:
                    raise DaskReadError("DASK_WORKER_OUTPUT_LIMIT")
                with path.open("rb") as stream:
                    observed = read_complete_frames(
                        stream,
                        schema=record_schema,
                        limits=record_limits,
                        frame_limits=request.frames,
                        profile=profile,
                    )
                returned = sum(len(memoryview(batch.offsets)) for batch in observed)
                if rows != returned:
                    raise DaskReadError("DASK_WORKER_OUTPUT_INVALID")
                if expected_rows is not None and rows != expected_rows[position]:
                    raise DaskReadError("DASK_SOURCE_CHANGED")
                total_rows += rows
                if total_rows > record_limits.rows:
                    raise DaskReadError("DASK_SOURCE_LIMIT")
                for batch in observed:
                    staged_bytes += (
                        len(memoryview(batch.offsets)) * 16
                        + len(memoryview(batch.words)) * 8
                    )
                    if staged_bytes > record_limits.staged_bytes:
                        raise DaskReadError("DASK_STAGING_LIMIT")
                digest.update(pack(">Q", rows) + bytes.fromhex(version))
                if retain:
                    batches.extend(observed)
        except DaskReadError:
            raise
        except OSError, ValueError, TypeError, FrameError:
            raise DaskReadError("DASK_WORKER_OUTPUT_INVALID") from None
    try:
        if array_source:
            checked_array = cast("DaskArray", frame)
            changed = (
                checked_array.shape,
                checked_array.chunks,
                checked_array.dtype,
            ) != metadata
        else:
            checked_frame = cast("dd.DataFrame", frame)
            changed = (
                checked_frame.npartitions,
                list(checked_frame.columns),
            ) != metadata
    except Exception:
        raise DaskReadError("DASK_GRAPH_INVALID") from None
    if changed:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    return _Observation(digest.hexdigest(), tuple(batches))


def dask_source_version(
    frame: "dd.DataFrame",
    *,
    schema: DaskSchema,
    limits: DaskLimits,
    worker_limits: DaskWorkerLimits,
) -> str:
    if (
        type(schema) is not DaskSchema
        or type(limits) is not DaskLimits
        or type(worker_limits) is not DaskWorkerLimits
    ):
        raise TypeError("Dask reader requires explicit schema and limits")
    first = _observe(frame, schema, limits, worker_limits, Profile.STRICT, retain=False)
    second = _observe(
        frame, schema, limits, worker_limits, Profile.STRICT, retain=False
    )
    if first.version != second.version:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    return first.version


def read_dask_batches(
    frame: "dd.DataFrame",
    *,
    sha256_hex: str,
    schema: DaskSchema,
    limits: DaskLimits,
    worker_limits: DaskWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if (
        type(schema) is not DaskSchema
        or type(limits) is not DaskLimits
        or type(worker_limits) is not DaskWorkerLimits
    ):
        raise TypeError("Dask reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("Dask source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(frame, schema, limits, worker_limits, selected, retain=True)
    if first.version != sha256_hex:
        raise DaskReadError("DASK_SOURCE_VERSION_MISMATCH")
    second = _observe(
        frame, schema, limits, worker_limits, Profile.STRICT, retain=False
    )
    if first.version != second.version:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    return first.batches


def dask_array_source_version(
    frame: "da.Array",
    *,
    schema: DaskArraySchema,
    limits: DaskArrayLimits,
    worker_limits: DaskWorkerLimits,
) -> str:
    if (
        type(schema) is not DaskArraySchema
        or type(limits) is not DaskArrayLimits
        or type(worker_limits) is not DaskWorkerLimits
    ):
        raise TypeError("Dask Array reader requires explicit schema and limits")
    first = _observe(frame, schema, limits, worker_limits, Profile.STRICT, retain=False)
    second = _observe(
        frame, schema, limits, worker_limits, Profile.STRICT, retain=False
    )
    if first.version != second.version:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    return first.version


def read_dask_array_batches(
    frame: "da.Array",
    *,
    sha256_hex: str,
    schema: DaskArraySchema,
    limits: DaskArrayLimits,
    worker_limits: DaskWorkerLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if (
        type(schema) is not DaskArraySchema
        or type(limits) is not DaskArrayLimits
        or type(worker_limits) is not DaskWorkerLimits
    ):
        raise TypeError("Dask Array reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("Dask source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(frame, schema, limits, worker_limits, selected, retain=True)
    if first.version != sha256_hex:
        raise DaskReadError("DASK_SOURCE_VERSION_MISMATCH")
    second = _observe(
        frame, schema, limits, worker_limits, Profile.STRICT, retain=False
    )
    if first.version != second.version:
        raise DaskReadError("DASK_SOURCE_CHANGED")
    return first.batches
