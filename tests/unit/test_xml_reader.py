from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import platform
import sys

import pytest

from pipewhy.execution._worker_errors import WorkerLimitError
from pipewhy.formats import xml_reader
from pipewhy.formats.xml_reader import XmlReadError, XmlWorkerLimits, read_xml_batches
from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlName, XmlSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def schema():
    return XmlSchema(
        XmlName("urn:x", "r"),
        XmlName("urn:x", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:x", "name"), "element", "text", False),
        ),
    )


def limits():
    return XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10)


def worker():
    return XmlWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000)


def source(tmp_path):
    data = b'<r xmlns="urn:x"><row id="1"><name>text</name></row><row id="2"/></r>'
    path = tmp_path / "rows.xml"
    path.write_bytes(data)
    return path, sha256(data).hexdigest()


def records(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_supervised_reader_returns_verified_records(tmp_path, profile):
    path, digest = source(tmp_path)
    result = read_xml_batches(
        path,
        sha256_hex=digest,
        schema=schema(),
        limits=limits(),
        worker_limits=worker(),
        profile=profile,
    )
    assert records(result) == [
        tuple(encode_record(row, profile=profile).words)
        for row in ([(1, 1), (2, "text")], [(1, 2)])
    ]


def test_wrong_version_stops_before_worker(tmp_path, monkeypatch):
    path, _ = source(tmp_path)

    def unexpected(*args):
        raise AssertionError("worker must not start")

    monkeypatch.setattr(xml_reader, "_launch", unexpected)
    with pytest.raises(XmlReadError, match="XML_SOURCE_VERSION_MISMATCH"):
        read_xml_batches(
            path,
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("failure", ["source", "output"])
def test_source_change_and_corrupt_output_never_return_records(
    tmp_path, monkeypatch, failure
):
    path, digest = source(tmp_path)
    launch = xml_reader._launch

    def interrupted(directory, options):
        launch(directory, options)
        if failure == "source":
            path.write_bytes(b"changed")
        else:
            (directory / "frames.bin").write_bytes(b"invalid")

    monkeypatch.setattr(xml_reader, "_launch", interrupted)
    reason = (
        "XML_SOURCE_CHANGED" if failure == "source" else "XML_WORKER_OUTPUT_INVALID"
    )
    with pytest.raises(XmlReadError, match=reason):
        read_xml_batches(
            path,
            sha256_hex=digest,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_timeout_and_bad_markup_return_sanitized_failures(tmp_path):
    path, digest = source(tmp_path)
    with pytest.raises(XmlReadError, match="XML_WORKER_TIMEOUT"):
        read_xml_batches(
            path,
            sha256_hex=digest,
            schema=schema(),
            limits=limits(),
            worker_limits=replace(worker(), timeout_ms=1),
        )
    data = b"<!DOCTYPE r><r/>"
    path.write_bytes(data)
    with pytest.raises(XmlReadError, match="XML_UNSUPPORTED_MARKUP"):
        read_xml_batches(
            path,
            sha256_hex=sha256(data).hexdigest(),
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


def test_unknown_worker_failure_is_sanitized(tmp_path, monkeypatch):
    path, digest = source(tmp_path)

    def fail(directory, options):
        (directory / "failure.code").write_text("sensitive details")
        raise WorkerLimitError("WORKER_FAILED")

    monkeypatch.setattr(xml_reader, "_launch", fail)
    with pytest.raises(XmlReadError, match="XML_WORKER_FAILED"):
        read_xml_batches(
            path,
            sha256_hex=digest,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


def test_invalid_configuration_and_missing_source_are_explicit(tmp_path):
    from typing import cast

    with pytest.raises(TypeError):
        read_xml_batches(
            cast(Path, None),
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
    with pytest.raises(XmlReadError, match="XML_IO_FAILED"):
        read_xml_batches(
            tmp_path / "missing.xml",
            sha256_hex="0" * 64,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )


def test_oversized_worker_output_fails_closed(tmp_path, monkeypatch):
    path, digest = source(tmp_path)

    def oversized(directory, options):
        (directory / "frames.bin").write_bytes(b"x" * (options.output_bytes + 1))

    monkeypatch.setattr(xml_reader, "_launch", oversized)
    with pytest.raises(XmlReadError, match="XML_WORKER_OUTPUT_INVALID"):
        read_xml_batches(
            path,
            sha256_hex=digest,
            schema=schema(),
            limits=limits(),
            worker_limits=worker(),
        )
