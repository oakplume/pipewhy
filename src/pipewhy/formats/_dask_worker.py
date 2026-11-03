"""Execute one trusted Dask partition inside the local process supervisor."""

from dataclasses import dataclass
from pathlib import Path
import pickle
from typing import cast

from pipewhy.formats._record_protocol import FrameError, FrameLimits, FrameWriter
from pipewhy.formats.pandas_reader import PandasReadError, _observe as observe_pandas
from pipewhy.formats.numpy_reader import NumpyReadError, _observe as observe_numpy
from pipewhy.formats.pandas_schema import PandasLimits, PandasSchema
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json


@dataclass(frozen=True)
class WorkerRequest:
    schema: PandasSchema | NumpySchema
    limits: PandasLimits | NumpyLimits
    frames: FrameLimits
    profile: Profile

    def to_bytes(self) -> bytes:
        if isinstance(self.limits, PandasLimits) and isinstance(
            self.schema, PandasSchema
        ):
            kind = "dataframe"
            limits = [
                self.limits.rows,
                self.limits.columns,
                self.limits.field_bytes,
                self.limits.staged_bytes,
                self.limits.batch_records,
                self.limits.batch_words,
            ]
        elif isinstance(self.limits, NumpyLimits) and isinstance(
            self.schema, NumpySchema
        ):
            kind = "array"
            limits = [
                self.limits.rows,
                self.limits.columns,
                self.limits.staged_bytes,
                self.limits.batch_records,
                self.limits.batch_words,
            ]
        else:
            raise ValueError("Dask worker schema and limits disagree")
        return canonical_json(
            {
                "kind": kind,
                "schema": self.schema.descriptor,
                "limits": limits,
                "frames": [self.frames.frame_bytes, self.frames.total_bytes],
                "profile": self.profile.value,
            }
        )

    @classmethod
    def from_bytes(cls, payload: bytes) -> "WorkerRequest":
        document = decode_json(payload)
        _fields(
            document,
            {"kind", "schema", "limits", "frames", "profile"},
            "Dask worker request",
        )
        if (
            type(document["limits"]) is not list
            or type(document["frames"]) is not list
            or len(document["frames"]) != 2
            or type(document["profile"]) is not str
        ):
            raise ValueError("Invalid Dask worker request")
        if document["kind"] == "dataframe" and len(document["limits"]) == 6:
            schema = PandasSchema.from_descriptor(document["schema"])
            limits = PandasLimits(*cast(list[int], document["limits"]))
        elif document["kind"] == "array" and len(document["limits"]) == 5:
            schema = NumpySchema.from_descriptor(document["schema"])
            limits = NumpyLimits(*cast(list[int], document["limits"]))
        else:
            raise ValueError("Invalid Dask worker request kind")
        return cls(
            schema,
            limits,
            FrameLimits(*cast(list[int], document["frames"])),
            Profile(document["profile"]),
        )


def run_staged_worker(directory: Path) -> None:
    with (directory / "request.json").open("rb") as stream:
        request = WorkerRequest.from_bytes(stream.read(65537))
    with (directory / "graph.bin").open("rb") as stream:
        partition = pickle.load(stream)
    from dask.delayed import Delayed

    if not isinstance(partition, Delayed):
        raise ValueError("Dask worker requires a delayed partition")
    value = partition.compute(scheduler="synchronous")
    if isinstance(request.schema, PandasSchema) and isinstance(
        request.limits, PandasLimits
    ):
        observation = observe_pandas(
            value, request.schema, request.limits, request.profile, retain=True
        )
    elif isinstance(request.schema, NumpySchema) and isinstance(
        request.limits, NumpyLimits
    ):
        observation = observe_numpy(
            value, request.schema, request.limits, request.profile, retain=True
        )
    else:
        raise ValueError("Dask worker schema and limits disagree")
    with (directory / "frames.bin").open("xb") as stream:
        writer = FrameWriter(
            stream, request.frames, schema=request.schema, profile=request.profile
        )
        for batch in observation.batches:
            writer.write_batch(batch)
        writer.finish()
    rows = sum(len(memoryview(batch.offsets)) for batch in observation.batches)
    (directory / "result.json").write_bytes(
        canonical_json({"version": observation.version, "rows": rows})
    )


def execute_staged_worker(directory: Path) -> int:
    try:
        run_staged_worker(directory)
    except (PandasReadError, NumpyReadError) as error:
        reason = "DASK_" + error.reason.removeprefix("PANDAS_").removeprefix("NUMPY_")
    except FrameError:
        reason = "DASK_WORKER_OUTPUT_LIMIT"
    except OSError, ValueError, TypeError, KeyError, pickle.PickleError:
        reason = "DASK_WORKER_INPUT_INVALID"
    except Exception:
        reason = "DASK_TASK_FAILED"
    else:
        return 0
    (directory / "failure.code").write_text(reason, encoding="ascii")
    return 1
