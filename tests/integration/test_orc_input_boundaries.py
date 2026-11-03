from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import platform
import sys

import pyarrow as pa
import pyarrow.orc as orc
import pytest

from pipewhy.formats import (
    OrcField,
    OrcLimits,
    OrcSchema,
    OrcWorkerLimits,
    read_orc_batches,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.integration.test_format_input_boundaries import decoded

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_orc_verified_memory_and_local_source_match(tmp_path, profile):
    path = tmp_path / "rows.orc"
    orc.write_table(
        pa.table(
            {"name": ["café", "e\u0301"], "count": pa.array([3, 4], type=pa.int64())}
        ),
        path,
        compression="zlib",
    )
    data = path.read_bytes()

    @contextmanager
    def opener(digest, limit):
        assert sha256(data).hexdigest() == digest and len(data) <= limit
        with BytesIO(data) as stream:
            yield stream
        assert sha256(data).hexdigest() == digest

    schema = OrcSchema((OrcField(0, "name", "text"), OrcField(1, "count", "int64")))
    limits = OrcLimits(
        100000, 90000, 90000, 262144, 100, 10, 1000, 10, 255, 1, 1000, 100
    )
    worker = OrcWorkerLimits(1024 * 1024 * 1024, 15000, 4000, 10000)
    options = {
        "sha256_hex": sha256(data).hexdigest(),
        "schema": schema,
        "limits": limits,
        "worker_limits": worker,
        "profile": profile,
    }
    local = decoded(read_orc_batches(path, **options))
    memory = decoded(read_orc_batches(opener, **options))
    expected = [
        tuple(encode_record([(0, name), (1, count)], profile=profile).words)
        for name, count in (("café", 3), ("e\u0301", 4))
    ]
    assert local == memory == expected
