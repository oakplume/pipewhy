from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import platform
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipewhy.adapters.parquet import ParquetSource
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.config import load_configuration
from pipewhy.snapshots import LocalSnapshotStore

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def configured(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "store"\n[sources.orders]\nkind = "parquet"\npath = "orders.parquet"\nsource_id = "orders"\n'
        'schema = { format = "pipewhy.parquet-schema", version = 1, fields = [{ id = 0, name = "amount", type = "int64", nullable = false }] }\n'
        "limits = { source_bytes = 100000, footer_bytes = 90000, thrift_string_bytes = 10000, thrift_container_items = 10000, field_bytes = 1000, field_count = 10, row_groups = 10, batch_records = 2, batch_words = 1000, max_records = 100 }\n"
        "worker = { memory_bytes = 1073741824, timeout_ms = 15000, frame_bytes = 4000, output_bytes = 10000 }\n",
        encoding="utf-8",
    )
    return config


def test_configuration_is_explicit_and_offline(tmp_path):
    config = configured(tmp_path)
    source = load_configuration(config).sources["orders"]
    assert isinstance(source, ParquetSource)
    assert source.namespace == "pipewhy.parquet.v1:orders"
    assert source.worker_limits.memory_bytes == 1073741824
    assert not source.path.exists()


def test_documented_toml_configuration_loads(tmp_path):
    documentation = (
        Path(__file__).parents[2] / "docs/user_guide/parquet.rst"
    ).read_text(encoding="utf-8")
    block = documentation.split(".. code-block:: toml\n", 1)[1].split(
        "Supply the lowercase", 1
    )[0]
    text = "\n".join(
        line[3:] if line.startswith("   ") else line for line in block.splitlines()
    )
    config = tmp_path / "pipewhy.toml"
    config.write_text(text, encoding="utf-8")
    source = load_configuration(config).sources["orders"]
    assert isinstance(source, ParquetSource)
    assert [field.name for field in source.schema.fields] == ["order_id", "label"]


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_cli_captures_and_reopens_parquet_offline(tmp_path, capsys):
    config = configured(tmp_path)
    output = BytesIO()
    pq.write_table(
        pa.Table.from_pylist(
            [{"amount": 1}, {"amount": 2}],
            schema=pa.schema([pa.field("amount", pa.int64(), nullable=False)]),
        ),
        output,
    )
    content = output.getvalue()
    path = tmp_path / "orders.parquet"
    path.write_bytes(content)
    status = main(
        [
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            sha256(content).hexdigest(),
            "--snapshot-id",
            "a" * 32,
            "--retain",
            "value",
            "--format",
            "json",
        ]
    )
    assert status == 0
    assert (
        json.loads(capsys.readouterr().out)["result"]["coverage"]["status"]
        == "COMPLETE"
    )
    path.unlink()
    bundle = load_capture(LocalSnapshotStore(tmp_path / "store").open("a" * 32))
    assert bundle.snapshot.metadata.returned_records == 2
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.retained(1) is not None


def test_unavailable_source_is_not_reported_as_empty_success(tmp_path, capsys):
    config = configured(tmp_path)
    status = main(
        [
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            "0" * 64,
            "--snapshot-id",
            "b" * 32,
            "--format",
            "json",
        ]
    )
    assert status == 4
    receipt = json.loads(capsys.readouterr().out)["result"]
    assert receipt["coverage"]["status"] == "UNAVAILABLE"
    assert "PARQUET_IO_FAILED" in receipt["coverage"]["failures"][0]


@pytest.mark.parametrize(
    "before,after",
    [
        ('kind = "parquet"', 'kind = "auto"'),
        ('source_id = "orders"', 'source_id = "../bad"'),
        ('type = "int64"', 'type = "float64"'),
        ("footer_bytes = 90000", "footer_bytes = 0"),
        ("memory_bytes = 1073741824", "memory_bytes = 0"),
        ("frame_bytes = 4000", "unexpected = 4000"),
    ],
)
def test_invalid_configuration_fails_before_source_access(tmp_path, before, after):
    config = configured(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace(before, after), encoding="utf-8"
    )
    with pytest.raises(ValueError):
        load_configuration(config)
