from hashlib import sha256
from dataclasses import replace
from pathlib import Path
import platform
import sys

import pytest

from pipewhy.formats.avro_reader import (
    AvroReadError,
    AvroWorkerLimits,
    read_avro_batches,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.unit.test_avro_container import limits, schema
from tests.unit.test_avro_reader import unpack

ROOT = Path(__file__).parents[1] / "fixtures" / "avro-apache"
DIGESTS = {
    "java-orders-null.avro": "8235755b5fd9fba0129f8a0c8d7ab3ce6142bc03de9131a9980bb8caeda5a8c1",
    "java-orders-deflate.avro": "c871da9cfa45ca331cff442e90386f31aa4ea92d0c96065315e3ba8ad38d29b2",
    "orders-null.avro": "e4713a92115e7fbbb8dc52c6c3705ba1c6a05b5c356b1794f98f83091a26aac0",
    "orders-deflate.avro": "cf633b4d4a095c67e708d1e6af0cbfcff49633890a4488c1b4e85511528bed43",
}
SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def fixture_schema(legacy=False):
    candidate = schema(legacy)
    return replace(
        candidate, writer_schema=candidate.writer_schema.replace('"Order"', '"Orders"')
    )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("name", list(DIGESTS))
def test_independent_java_and_python_writer_records(name, profile):
    path = ROOT / name
    version = sha256(path.read_bytes()).hexdigest()
    assert version == DIGESTS[name]
    legacy = name == "orders-deflate.avro"
    batches = read_avro_batches(
        path,
        sha256_hex=version,
        schema=fixture_schema(legacy),
        limits=limits(),
        worker_limits=AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
        profile=profile,
    )
    expected = [
        tuple(encode_record([(1, identifier), (2, label)], profile=profile).words)
        for identifier, label in ((-1, "café"), (2, None), (0, "e\u0301"))
    ]
    assert unpack(batches) == expected


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_legacy_python_deflate_is_not_silently_enabled():
    path = ROOT / "orders-deflate.avro"
    with pytest.raises(AvroReadError, match="AVRO_INPUT_INVALID"):
        read_avro_batches(
            path,
            sha256_hex=DIGESTS[path.name],
            schema=fixture_schema(),
            limits=limits(),
            worker_limits=AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
        )
