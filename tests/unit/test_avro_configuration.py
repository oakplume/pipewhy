from pathlib import Path

import pytest

from pipewhy.adapters.avro import AvroSource
from pipewhy.cli.config import load_configuration

CONFIG = """schema_version = 1
[store]
path = "store"
[sources.orders]
kind = "avro"
path = "orders.avro"
source_id = "orders"
schema = { format = "pipewhy.avro-schema", version = 1, writer_schema = { type = "record", name = "Order", fields = [{ name = "id", type = "long" }, { name = "label", type = ["null", "string"] }] }, fields = [{ id = 1, name = "id", type = "long", nullable = false }, { id = 2, name = "label", type = "string", nullable = true }], codecs = ["null", "deflate"], allow_apache_legacy_deflate = false }
limits = { source_bytes = 100000, metadata_bytes = 10000, metadata_entries = 10, schema_bytes = 10000, schema_depth = 10, field_count = 10, compressed_block_bytes = 10000, decompressed_block_bytes = 10000, block_records = 100, max_records = 100, field_bytes = 1000, batch_records = 10, batch_words = 1000 }
worker = { memory_bytes = 1073741824, timeout_ms = 15000, frame_bytes = 4000, output_bytes = 10000 }
"""


def load(tmp_path, text):
    path = tmp_path / "pipewhy.toml"
    path.write_text(text, encoding="utf-8")
    return load_configuration(path)


def test_explicit_avro_configuration_resolves_offline_paths(tmp_path):
    configuration = load(tmp_path, CONFIG)
    source = configuration.sources["orders"]
    assert type(source) is AvroSource
    assert source.path == tmp_path / "orders.avro"
    assert source.schema.allow_apache_legacy_deflate is False
    assert source.limits.decompressed_block_bytes == 10000
    assert source.worker_limits.memory_bytes == 1073741824
    assert not source.path.exists()


@pytest.mark.parametrize(
    "before,after",
    [
        ('source_id = "orders"', 'source_id = "../bad"'),
        ("decompressed_block_bytes = 10000", "decompressed_block_bytes = 0"),
        ("schema_depth = 10,", ""),
        ("allow_apache_legacy_deflate = false", "allow_apache_legacy_deflate = 1"),
        ('codecs = ["null", "deflate"]', 'codecs = ["snappy"]'),
        ("timeout_ms = 15000", "timeout_ms = 0"),
    ],
)
def test_invalid_or_missing_avro_controls_fail_closed(tmp_path, before, after):
    with pytest.raises(ValueError):
        load(tmp_path, CONFIG.replace(before, after))


def test_documented_configuration_is_valid(tmp_path):
    text = (Path(__file__).parents[2] / "docs/user_guide/avro.rst").read_text(
        encoding="utf-8"
    )
    marker = ".. code-block:: toml\n\n"
    block = text.split(marker, 1)[1].split("\n\n", 1)[0]
    configuration = load(
        tmp_path, "\n".join(line[3:] for line in block.splitlines()) + "\n"
    )
    assert type(configuration.sources["orders"]) is AvroSource
