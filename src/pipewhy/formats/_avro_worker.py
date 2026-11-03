"""Decode a verified staged Avro source into bounded record frames."""

from dataclasses import dataclass, fields
from pathlib import Path
import re
from typing import cast

from pipewhy.formats._record_protocol import FrameError, FrameLimits, FrameWriter
from pipewhy.formats.avro_schema import AvroLimits, AvroSchema
from pipewhy.formats.source import SourceError, verified_local_file
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import canonical_json, decode_json


@dataclass(frozen=True)
class WorkerRequest:
    sha256_hex: str
    schema: AvroSchema
    limits: AvroLimits
    frames: FrameLimits
    profile: Profile

    def __post_init__(self) -> None:
        if (
            type(self.sha256_hex) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.sha256_hex) is None
        ):
            raise ValueError("Invalid Avro worker source identity")
        if (
            type(self.schema) is not AvroSchema
            or type(self.limits) is not AvroLimits
            or type(self.frames) is not FrameLimits
            or type(self.profile) is not Profile
        ):
            raise TypeError("Avro worker requires explicit schema, limits and profile")

    def to_bytes(self) -> bytes:
        payload = canonical_json(
            {
                "format": "pipewhy.avro-worker-request",
                "version": 1,
                "sha256": self.sha256_hex,
                "schema": self.schema.descriptor,
                "limits": [
                    getattr(self.limits, item.name) for item in fields(AvroLimits)
                ],
                "frames": [self.frames.frame_bytes, self.frames.total_bytes],
                "profile": self.profile.value,
            }
        )
        if len(payload) > 65536:
            raise ValueError("Avro worker request exceeds its limit")
        return payload

    @classmethod
    def from_bytes(cls, payload: bytes) -> "WorkerRequest":
        if type(payload) is not bytes or not 1 <= len(payload) <= 65536:
            raise ValueError("Invalid Avro worker request")
        try:
            value = decode_json(payload)
        except ValueError, UnicodeDecodeError, RecursionError:
            raise ValueError("Invalid Avro worker request") from None
        if type(value) is not dict or set(value) != {
            "format",
            "version",
            "sha256",
            "schema",
            "limits",
            "frames",
            "profile",
        }:
            raise ValueError("Invalid Avro worker request")
        document = cast(dict[str, object], value)
        if (
            document["format"] != "pipewhy.avro-worker-request"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["limits"]) is not list
            or len(document["limits"]) != len(fields(AvroLimits))
            or type(document["frames"]) is not list
            or len(document["frames"]) != 2
            or type(document["profile"]) is not str
        ):
            raise ValueError("Invalid Avro worker request")
        return cls(
            cast(str, document["sha256"]),
            AvroSchema.from_descriptor(document["schema"]),
            AvroLimits(*cast(list[int], document["limits"])),
            FrameLimits(*cast(list[int], document["frames"])),
            Profile(document["profile"]),
        )


def run_staged_worker(directory: Path) -> None:
    from pipewhy.formats._avro_decode import decode_in_worker

    with (directory / "request.json").open("rb") as request_file:
        request = WorkerRequest.from_bytes(request_file.read(65537))
    with (directory / "frames.bin").open("xb") as output:
        writer = FrameWriter(
            output, request.frames, schema=request.schema, profile=request.profile
        )
        with verified_local_file(
            directory / "source.avro",
            sha256_hex=request.sha256_hex,
            byte_limit=request.limits.source_bytes,
        ) as source:
            for batch in decode_in_worker(
                source,
                schema=request.schema,
                limits=request.limits,
                profile=request.profile,
            ):
                writer.write_batch(batch)
        writer.finish()


def execute_staged_worker(directory: Path) -> int:
    from pipewhy.formats._avro_decode import AvroDecodeError

    try:
        run_staged_worker(directory)
    except AvroDecodeError as error:
        reason = error.reason
    except SourceError as error:
        reason = "AVRO_" + error.reason
    except FrameError:
        reason = "AVRO_WORKER_OUTPUT_LIMIT"
    except OSError, ValueError, TypeError:
        reason = "AVRO_WORKER_INPUT_INVALID"
    else:
        return 0
    (directory / "failure.code").write_text(reason, encoding="ascii")
    return 1
