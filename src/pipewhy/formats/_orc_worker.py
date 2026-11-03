"""Read one verified staged Orc source into bounded result frames."""

from dataclasses import dataclass
from pathlib import Path
import re
from typing import cast

from pipewhy.formats._orc_decode import OrcDecodeError, decode_in_worker
from pipewhy.formats._record_protocol import FrameError, FrameLimits, FrameWriter
from pipewhy.formats.orc_schema import OrcLimits, OrcSchema
from pipewhy.formats.source import SourceError, verified_local_file
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import canonical_json, decode_json


@dataclass(frozen=True)
class WorkerRequest:
    sha256_hex: str
    schema: OrcSchema
    limits: OrcLimits
    frames: FrameLimits
    profile: Profile

    def __post_init__(self) -> None:
        if (
            type(self.sha256_hex) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.sha256_hex) is None
        ):
            raise ValueError("Invalid Orc worker source identity")
        if (
            type(self.schema) is not OrcSchema
            or type(self.limits) is not OrcLimits
            or type(self.frames) is not FrameLimits
            or type(self.profile) is not Profile
        ):
            raise TypeError("Orc worker requires explicit schema, limits and profile")

    def to_bytes(self) -> bytes:
        limits = self.limits
        payload = canonical_json(
            {
                "format": "pipewhy.orc-worker-request",
                "version": 1,
                "sha256": self.sha256_hex,
                "schema": self.schema.descriptor,
                "limits": [
                    limits.source_bytes,
                    limits.metadata_bytes,
                    limits.footer_decoded_bytes,
                    limits.compression_chunk_bytes,
                    limits.stripe_records,
                    limits.stripe_count,
                    limits.field_bytes,
                    limits.field_count,
                    limits.postscript_bytes,
                    limits.batch_records,
                    limits.batch_words,
                    limits.max_records,
                ],
                "frames": [self.frames.frame_bytes, self.frames.total_bytes],
                "profile": self.profile.value,
            }
        )
        if len(payload) > 65536:
            raise ValueError("Orc worker request exceeds its limit")
        return payload

    @classmethod
    def from_bytes(cls, payload: bytes) -> "WorkerRequest":
        if type(payload) is not bytes or not 1 <= len(payload) <= 65536:
            raise ValueError("Invalid Orc worker request")
        try:
            value = decode_json(payload)
        except ValueError, UnicodeDecodeError, RecursionError:
            raise ValueError("Invalid Orc worker request") from None
        if type(value) is not dict or set(value) != {
            "format",
            "version",
            "sha256",
            "schema",
            "limits",
            "frames",
            "profile",
        }:
            raise ValueError("Invalid Orc worker request")
        document = cast(dict[str, object], value)
        if (
            document["format"] != "pipewhy.orc-worker-request"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["limits"]) is not list
            or len(document["limits"]) != 12
            or type(document["frames"]) is not list
            or len(document["frames"]) != 2
            or type(document["profile"]) is not str
        ):
            raise ValueError("Invalid Orc worker request")
        return cls(
            cast(str, document["sha256"]),
            OrcSchema.from_descriptor(document["schema"]),
            OrcLimits(*cast(list[int], document["limits"])),
            FrameLimits(*cast(list[int], document["frames"])),
            Profile(document["profile"]),
        )


def run_staged_worker(directory: Path) -> None:
    with (directory / "request.json").open("rb") as request_file:
        request = WorkerRequest.from_bytes(request_file.read(65537))
    with (directory / "frames.bin").open("xb") as output:
        writer = FrameWriter(
            output, request.frames, schema=request.schema, profile=request.profile
        )
        with verified_local_file(
            directory / "source.orc",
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
    try:
        run_staged_worker(directory)
    except OrcDecodeError as error:
        reason = error.reason
    except SourceError as error:
        reason = "ORC_" + error.reason
    except FrameError:
        reason = "ORC_WORKER_OUTPUT_LIMIT"
    except OSError, ValueError, TypeError:
        reason = "ORC_WORKER_INPUT_INVALID"
    else:
        return 0
    (directory / "failure.code").write_text(reason, encoding="ascii")
    return 1
