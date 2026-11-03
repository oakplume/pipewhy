import csv
from hashlib import sha256
from io import BytesIO, StringIO
import json
import platform
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.helpers.cli import invoke

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_console_parquet_scan_and_offline_comparison(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "store"\n[sources.orders]\nkind = "parquet"\npath = "orders.parquet"\nsource_id = "orders"\n'
        'schema = { format = "pipewhy.parquet-schema", version = 1, fields = [{ id = 0, name = "amount", type = "int64", nullable = false }] }\n'
        "limits = { source_bytes = 100000, footer_bytes = 90000, thrift_string_bytes = 10000, thrift_container_items = 10000, field_bytes = 1000, field_count = 10, row_groups = 10, batch_records = 2, batch_words = 1000, max_records = 100 }\n"
        "worker = { memory_bytes = 1073741824, timeout_ms = 15000, frame_bytes = 4000, output_bytes = 10000 }\n",
        encoding="utf-8",
    )
    path = tmp_path / "orders.parquet"
    for identifier, amount in (("a" * 32, 1), ("b" * 32, 2)):
        output = BytesIO()
        table = pa.Table.from_pylist(
            [{"amount": amount}],
            schema=pa.schema([pa.field("amount", pa.int64(), nullable=False)]),
        )
        pq.write_table(table, output, compression="zstd")
        content = output.getvalue()
        path.write_bytes(content)
        result = invoke(
            tmp_path,
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            sha256(content).hexdigest(),
            "--snapshot-id",
            identifier,
            "--retain",
            "value",
            "--format",
            "json",
        )
        assert result.returncode == 0 and not result.stderr
        assert json.loads(result.stdout)["result"]["coverage"]["status"] == "COMPLETE"
    path.unlink()
    config.unlink()
    common = ["--store", str(tmp_path / "store")]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *common, "--format", "json")
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *common, "--format", "json")
    assert same.returncode == 0 and not same.stderr
    assert json.loads(same.stdout)["result"]["columns"]["status"] == [0, 0]
    metadata = tmp_path / "diff.metadata.json"
    exported = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        *common,
        "--format",
        "csv",
        "--metadata",
        str(metadata),
    )
    assert exported.returncode == 1 and not exported.stderr
    assert (
        json.loads(metadata.read_bytes())["primary"]["sha256"]
        == sha256(exported.stdout).hexdigest()
    )
    assert [
        int(row["status"])
        for row in csv.DictReader(StringIO(exported.stdout.decode("utf-8")))
    ] == [1, 1]
