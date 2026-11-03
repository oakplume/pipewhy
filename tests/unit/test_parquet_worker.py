from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import json
from typing import cast

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.formats._parquet_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._parquet_worker import (
    WorkerRequest,
    execute_staged_worker,
    run_staged_worker,
)
from pipewhy.formats.parquet_schema import ParquetField, ParquetLimits, ParquetSchema
from pipewhy.formats.source import SourceError
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile


def fixture():
    table = pa.Table.from_pylist(
        [{"amount": 1, "name": "one"}, {"amount": 2, "name": None}],
        schema=pa.schema(
            [
                pa.field("amount", pa.int64(), nullable=False),
                pa.field("name", pa.string()),
            ]
        ),
    )
    output = BytesIO()
    pq.write_table(table, output, compression="zstd")
    return output.getvalue()


def request(content):
    return WorkerRequest(
        sha256(content).hexdigest(),
        ParquetSchema(
            (ParquetField(1, "amount", "int64"), ParquetField(2, "name", "text", True))
        ),
        ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 1, 1000, 100),
        FrameLimits(4000, 10000),
        Profile.STRICT,
    )


def prepare(directory, content, worker_request):
    (directory / "source.parquet").write_bytes(content)
    (directory / "request.json").write_bytes(worker_request.to_bytes())


def test_request_round_trip_preserves_explicit_inputs():
    original = request(fixture())
    assert WorkerRequest.from_bytes(original.to_bytes()) == original
    assert replace(original, profile=Profile.LOGICAL).to_bytes() != original.to_bytes()


@pytest.mark.parametrize("bad", ["", "A" * 64, "0" * 63, "z" * 64, None])
def test_request_rejects_invalid_source_identity(bad):
    with pytest.raises(ValueError):
        replace(request(fixture()), sha256_hex=cast(str, bad))


@pytest.mark.parametrize(
    "payload",
    [b"", b"x" * 65537, b"[]", b"{}", b'{"x":1,"x":2}', b'{"format":true}', b"\xff"],
)
def test_request_rejects_invalid_serialized_inputs(payload):
    with pytest.raises(ValueError):
        WorkerRequest.from_bytes(payload)


@pytest.mark.parametrize(
    "field,value",
    [
        ("format", "other"),
        ("version", True),
        ("limits", []),
        ("frames", []),
        ("profile", None),
        ("sha256", "invalid"),
    ],
)
def test_request_rejects_invalid_fields(field, value):
    document = json.loads(request(fixture()).to_bytes())
    document[field] = value
    with pytest.raises((ValueError, TypeError)):
        WorkerRequest.from_bytes(json.dumps(document).encode())


def test_complete_staged_worker_produces_verified_frames(tmp_path):
    content = fixture()
    worker_request = request(content)
    prepare(tmp_path, content, worker_request)
    run_staged_worker(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as source:
        batches = read_complete_frames(
            source,
            schema=worker_request.schema,
            limits=worker_request.limits,
            frame_limits=worker_request.frames,
            profile=worker_request.profile,
        )
    assert (
        sum(
            len(batch_views(batch.words, batch.offsets, batch.lengths)[1])
            for batch in batches
        )
        == 2
    )


def test_request_requires_typed_inputs_and_bounded_serialization():
    original = request(fixture())
    with pytest.raises(TypeError):
        replace(original, schema=cast(ParquetSchema, None))
    oversized = ParquetSchema((ParquetField(1, "x" * 66000, "text"),))
    with pytest.raises(ValueError, match="request exceeds"):
        replace(original, schema=oversized).to_bytes()


def test_wrong_source_identity_never_produces_a_complete_result(tmp_path):
    content = fixture()
    worker_request = replace(request(content), sha256_hex="0" * 64)
    prepare(tmp_path, content, worker_request)
    with pytest.raises(SourceError):
        run_staged_worker(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as source:
        with pytest.raises(FrameError):
            read_complete_frames(
                source,
                schema=worker_request.schema,
                limits=worker_request.limits,
                frame_limits=worker_request.frames,
                profile=worker_request.profile,
            )


def test_output_limit_failure_has_no_completion_marker(tmp_path):
    content = fixture()
    worker_request = replace(request(content), frames=FrameLimits(65, 10000))
    prepare(tmp_path, content, worker_request)
    with pytest.raises(FrameError, match="limit exceeded"):
        run_staged_worker(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as source:
        with pytest.raises(FrameError):
            read_complete_frames(
                source,
                schema=worker_request.schema,
                limits=worker_request.limits,
                frame_limits=worker_request.frames,
                profile=worker_request.profile,
            )


@pytest.mark.parametrize("failure", ["none", "source", "output", "input", "footer"])
def test_worker_reports_only_sanitized_failure_categories(tmp_path, failure):
    content = fixture()
    worker_request = request(content)
    if failure == "source":
        worker_request = replace(worker_request, sha256_hex="0" * 64)
    elif failure == "output":
        worker_request = replace(worker_request, frames=FrameLimits(65, 10000))
    elif failure == "footer":
        content = b"invalid"
        worker_request = request(content)
    if failure != "input":
        prepare(tmp_path, content, worker_request)
    result = execute_staged_worker(tmp_path)
    if failure == "none":
        assert result == 0 and not (tmp_path / "failure.code").exists()
    else:
        expected = {
            "source": "PARQUET_SOURCE_VERSION_MISMATCH",
            "output": "PARQUET_WORKER_OUTPUT_LIMIT",
            "input": "PARQUET_WORKER_INPUT_INVALID",
            "footer": "PARQUET_INVALID_FOOTER",
        }
        assert (
            result == 1
            and (tmp_path / "failure.code").read_text(encoding="ascii")
            == expected[failure]
        )
