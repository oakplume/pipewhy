from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import platform
import sys

import pytest

from pipewhy.formats import (
    XmlField,
    XmlLimits,
    XmlName,
    XmlSchema,
    XmlWorkerLimits,
    read_xml_batches,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.integration.test_format_input_boundaries import decoded

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_xml_verified_memory_and_local_source_match(tmp_path, profile):
    path = tmp_path / "rows.xml"
    data = '<root xmlns="urn:x"><row id="1"><name>café</name></row><row id="2"/></root>'.encode()
    path.write_bytes(data)

    @contextmanager
    def opener(digest, limit):
        assert sha256(data).hexdigest() == digest and len(data) <= limit
        with BytesIO(data) as stream:
            yield stream
        assert sha256(data).hexdigest() == digest

    schema = XmlSchema(
        XmlName("urn:x", "root"),
        XmlName("urn:x", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:x", "name"), "element", "text", False),
        ),
    )
    options = {
        "sha256_hex": sha256(data).hexdigest(),
        "schema": schema,
        "limits": XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10),
        "worker_limits": XmlWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
        "profile": profile,
    }
    local = decoded(read_xml_batches(path, **options))
    memory = decoded(read_xml_batches(opener, **options))
    expected = [
        tuple(encode_record(row, profile=profile).words)
        for row in ([(1, 1), (2, "café")], [(1, 2)])
    ]
    assert local == memory == expected
