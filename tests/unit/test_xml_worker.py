from dataclasses import replace
from hashlib import sha256
from io import BytesIO
import json

import pytest

from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    read_complete_frames,
)
from pipewhy.formats._xml_worker import (
    WorkerRequest,
    execute_staged_worker,
    run_staged_worker,
)
from pipewhy.formats.source import SourceError
from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlName, XmlSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile


def content():
    return b'<r xmlns="urn:x"><row id="1"><name>text</name></row><row id="2"/></r>'


def schema():
    return XmlSchema(
        XmlName("urn:x", "r"),
        XmlName("urn:x", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:x", "name"), "element", "text", False),
        ),
    )


def request(data=None):
    data = content() if data is None else data
    return WorkerRequest(
        sha256(data).hexdigest(),
        schema(),
        XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10),
        FrameLimits(4000, 10000),
        Profile.STRICT,
    )


def prepare(directory, data, req):
    (directory / "source.xml").write_bytes(data)
    (directory / "request.json").write_bytes(req.to_bytes())


def test_request_roundtrip_and_real_worker_frames(tmp_path):
    req = request()
    assert WorkerRequest.from_bytes(req.to_bytes()) == req
    prepare(tmp_path, content(), req)
    run_staged_worker(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as stream:
        batches = read_complete_frames(
            stream,
            schema=req.schema,
            limits=req.limits,
            frame_limits=req.frames,
            profile=req.profile,
        )
    assert sum(len(batch_views(b.words, b.offsets, b.lengths)[1]) for b in batches) == 2


@pytest.mark.parametrize("bad", ["", "A" * 64, "0" * 63, "z" * 64, None])
def test_worker_rejects_invalid_identity(bad):
    with pytest.raises(ValueError):
        replace(request(), sha256_hex=bad)


@pytest.mark.parametrize(
    "payload", [b"", b"x" * 65537, b"[]", b"{}", b'{"x":1,"x":2}', b"\xff"]
)
def test_worker_rejects_malformed_requests(payload):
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
        ("sha256", "bad"),
    ],
)
def test_worker_request_validates_every_control_field(field, value):
    document = json.loads(request().to_bytes())
    document[field] = value
    with pytest.raises((ValueError, TypeError)):
        WorkerRequest.from_bytes(json.dumps(document).encode())


def test_bad_source_and_output_cannot_form_complete_frames(tmp_path):
    req = replace(request(), sha256_hex="0" * 64)
    prepare(tmp_path, content(), req)
    with pytest.raises(SourceError):
        run_staged_worker(tmp_path)
    with (tmp_path / "frames.bin").open("rb") as stream, pytest.raises(FrameError):
        read_complete_frames(
            stream, schema=req.schema, limits=req.limits, frame_limits=req.frames
        )


@pytest.mark.parametrize(
    "failure,reason",
    [
        ("source", "XML_SOURCE_VERSION_MISMATCH"),
        ("input", "XML_WORKER_INPUT_INVALID"),
        ("output", "XML_WORKER_OUTPUT_LIMIT"),
        ("markup", "XML_UNSUPPORTED_MARKUP"),
    ],
)
def test_worker_emits_only_sanitized_failure_codes(tmp_path, failure, reason):
    data = content()
    req = request()
    if failure == "source":
        req = replace(req, sha256_hex="0" * 64)
    if failure == "output":
        req = replace(req, frames=FrameLimits(65, 10000))
    if failure == "markup":
        data = b"<!DOCTYPE r><r/>"
        req = request(data)
    if failure != "input":
        prepare(tmp_path, data, req)
    assert execute_staged_worker(tmp_path) == 1
    assert (tmp_path / "failure.code").read_text(encoding="ascii") == reason


def test_successful_worker_does_not_write_failure_code(tmp_path):
    prepare(tmp_path, content(), request())
    assert execute_staged_worker(tmp_path) == 0
    assert not (tmp_path / "failure.code").exists()
