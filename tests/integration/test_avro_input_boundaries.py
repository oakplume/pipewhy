from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import json
import platform
import sys

from avro.datafile import DataFileWriter
from avro.io import DatumWriter
from avro.schema import parse
import pytest

from pipewhy.formats import (
    AvroField,
    AvroLimits,
    AvroSchema,
    AvroWorkerLimits,
    CsvField,
    CsvLimits,
    CsvSchema,
    iter_csv_batches,
    read_avro_batches,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.integration.test_format_input_boundaries import decoded

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
@pytest.mark.parametrize("profile", list(Profile))
def test_avro_and_csv_match_across_verified_input_boundaries(tmp_path, profile):
    writer = {
        "type": "record",
        "name": "Row",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "count", "type": "long"},
        ],
    }
    path = tmp_path / "rows.avro"
    with path.open("wb") as stream:
        with DataFileWriter(
            stream, DatumWriter(), parse(json.dumps(writer)), codec="null"
        ) as output:
            output.append({"name": "café", "count": 3})
            output.append({"name": "e\u0301", "count": 4})
    avro = path.read_bytes()
    csv_data = "name,count\ncafé,3\ne\u0301,4\n".encode()

    @contextmanager
    def memory(data, digest, limit):
        assert sha256(data).hexdigest() == digest and len(data) <= limit
        with BytesIO(data) as stream:
            yield stream
        assert sha256(data).hexdigest() == digest

    def opener(data):
        return lambda digest, limit: memory(data, digest, limit)

    avro_schema = AvroSchema(
        json.dumps(writer),
        (AvroField(0, "name", "string"), AvroField(1, "count", "long")),
        ("null",),
    )
    avro_limits = AvroLimits(
        100000, 10000, 10, 10000, 10, 10, 10000, 10000, 100, 100, 1000, 1, 1000
    )
    worker = AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000)
    avro_rows = decoded(
        read_avro_batches(
            opener(avro),
            sha256_hex=sha256(avro).hexdigest(),
            schema=avro_schema,
            limits=avro_limits,
            worker_limits=worker,
            profile=profile,
        )
    )
    csv_rows = decoded(
        iter_csv_batches(
            opener(csv_data),
            sha256_hex=sha256(csv_data).hexdigest(),
            schema=CsvSchema(
                (CsvField(0, "name", "text"), CsvField(1, "count", "int64"))
            ),
            limits=CsvLimits(4096, 1024, 256, 8, 1, 1024, 100),
            profile=profile,
        )
    )
    expected = [
        tuple(encode_record([(0, name), (1, count)], profile=profile).words)
        for name, count in (("café", 3), ("e\u0301", 4))
    ]
    assert avro_rows == csv_rows == expected
