from pathlib import Path

import pytest

from pipewhy.adapters.xml import XmlSource
from pipewhy.cli.config import load_configuration

CONFIG = """schema_version = 1
[store]
path = "store"
[sources.orders]
kind = "xml"
path = "orders.xml"
source_id = "orders"
schema = { format = "pipewhy.xml-schema", version = 1, root = {namespace = "urn:x", local = "root"}, record = {namespace = "urn:x", local = "row"}, fields = [{id = 1, name = {namespace = "", local = "id"}, location = "attribute", type = "int64", required = true}] }
limits = { source_bytes = 4096, token_bytes = 512, record_bytes = 512, field_bytes = 128, field_count = 8, depth = 3, batch_records = 1, batch_words = 1000, max_records = 10 }
worker = { memory_bytes = 536870912, timeout_ms = 15000, frame_bytes = 4000, output_bytes = 10000 }
"""


def load(tmp_path, text=CONFIG):
    path = tmp_path / "pipewhy.toml"
    path.write_text(text, encoding="utf-8")
    return load_configuration(path)


def test_configuration_is_explicit_and_does_not_read_source(tmp_path):
    source = load(tmp_path).sources["orders"]
    assert isinstance(source, XmlSource)
    assert source.namespace == "pipewhy.xml.v1:orders"
    assert not source.path.exists()


@pytest.mark.parametrize(
    "before,after",
    [
        ('kind = "xml"', 'kind = "auto"'),
        ('source_id = "orders"', 'source_id = "../bad"'),
        ('type = "int64"', 'type = "float64"'),
        ("token_bytes = 512", "token_bytes = 0"),
        ("memory_bytes = 536870912", "memory_bytes = 0"),
        ("frame_bytes = 4000", "unknown = 4000"),
    ],
)
def test_invalid_configuration_is_rejected(tmp_path, before, after):
    with pytest.raises(ValueError):
        load(tmp_path, CONFIG.replace(before, after))
