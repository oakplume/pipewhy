from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import json
from typing import cast

import pytest

from pipewhy.formats._avro_worker import (
    WorkerRequest,
    execute_staged_worker,
)
from pipewhy.formats._record_protocol import FrameLimits, read_complete_frames
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from tests.unit.test_avro_container import limits, make_file, schema


def staged(path, content, *, version=None, frames=None):
    request = WorkerRequest(
        version or sha256(content).hexdigest(),
        schema(),
        limits(),
        frames or FrameLimits(4000, 10000),
        Profile.STRICT,
    )
    (path / "source.avro").write_bytes(content)
    (path / "request.json").write_bytes(request.to_bytes())
    return request


def test_worker_writes_verified_frames_and_round_trips_request(tmp_path):
    request = staged(tmp_path, make_file(tmp_path))
    assert WorkerRequest.from_bytes(request.to_bytes()) == request
    assert execute_staged_worker(tmp_path) == 0
    result = read_complete_frames(
        BytesIO((tmp_path / "frames.bin").read_bytes()),
        schema=request.schema,
        limits=request.limits,
        frame_limits=request.frames,
        profile=request.profile,
    )
    assert (
        sum(
            len(batch_views(batch.words, batch.offsets, batch.lengths)[1])
            for batch in result
        )
        == 2
    )


@pytest.mark.parametrize(
    "mutate",
    [
        {"format": "other"},
        {"version": True},
        {"sha256": "bad"},
        {"limits": []},
        {"frames": []},
        {"profile": "invalid"},
        {"schema": None},
    ],
)
def test_worker_request_rejects_invalid_parameters(tmp_path, mutate):
    request = staged(tmp_path, make_file(tmp_path))
    data = json.loads(request.to_bytes())
    with pytest.raises((ValueError, TypeError)):
        WorkerRequest.from_bytes(json.dumps(data | mutate).encode())


@pytest.mark.parametrize("payload", [b"", b"x", b"[]", b"x" * 65537])
def test_worker_rejects_invalid_serialized_requests(payload):
    with pytest.raises(ValueError):
        WorkerRequest.from_bytes(payload)


def test_worker_checks_source_version_and_sanitizes_failures(tmp_path):
    staged(tmp_path, make_file(tmp_path), version="0" * 64)
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "AVRO_SOURCE_VERSION_MISMATCH"


def test_decoder_failure_is_sanitized_and_cannot_publish_complete_frames(tmp_path):
    staged(tmp_path, b"bad")
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "AVRO_INPUT_INVALID"


def test_worker_output_limit_is_explicit(tmp_path):
    staged(tmp_path, make_file(tmp_path), frames=FrameLimits(100, 120))
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "AVRO_WORKER_OUTPUT_LIMIT"


def test_worker_invalid_request_is_sanitized(tmp_path):
    (tmp_path / "request.json").write_bytes(b"invalid")
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text() == "AVRO_WORKER_INPUT_INVALID"


def test_invalid_worker_construction_and_oversized_schema_request():
    request = WorkerRequest(
        "0" * 64, schema(), limits(), FrameLimits(4000, 10000), Profile.STRICT
    )
    with pytest.raises(TypeError):
        replace(request, limits=cast(object, None))
    oversized = replace(
        request.schema,
        writer_schema=request.schema.writer_schema.replace(
            '"Order"', '"Order", "doc": "' + "a" * 65536 + '"'
        ),
    )
    with pytest.raises(ValueError, match="exceeds"):
        replace(request, schema=oversized).to_bytes()
