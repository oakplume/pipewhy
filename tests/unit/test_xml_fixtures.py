from hashlib import sha256
from pathlib import Path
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
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_hand_authored_xml_fixture_matches_expected_values(profile):
    path = Path(__file__).parents[1] / "fixtures" / "xml" / "records.xml"
    schema = XmlSchema(
        XmlName("urn:orders", "root"),
        XmlName("urn:orders", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:orders", "name"), "element", "text", False),
        ),
    )
    batches = read_xml_batches(
        path,
        sha256_hex=sha256(path.read_bytes()).hexdigest(),
        schema=schema,
        limits=XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10),
        worker_limits=XmlWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
        profile=profile,
    )
    actual = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        actual.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    expected = [[(1, 1), (2, "café & tea")], [(1, 2), (2, "")], [(1, 3)]]
    assert actual == [
        tuple(encode_record(row, profile=profile).words) for row in expected
    ]
