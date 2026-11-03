from hashlib import sha256
import json

import pytest

from pipewhy.adapters.json_document import JsonDocumentSource
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.config import load_configuration
from pipewhy.snapshots import LocalSnapshotStore


def configured(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "store"\n[sources.orders]\nkind = "json-document"\npath = "orders.json"\nsource_id = "orders"\n'
        'schema = { format = "pipewhy.json-document-schema", version = 1, framing = "array", fields = [{ id = 0, name = "amount", type = "int64", required = true, nullable = false }] }\n'
        "limits = { source_bytes = 4096, document_bytes = 4096, field_bytes = 256, field_count = 8, batch_records = 2, batch_words = 1024, max_records = 100, number_bytes = 32, decimal_exponent = 100 }\n",
        encoding="utf-8",
    )
    return config


def test_explicit_configuration_is_offline(tmp_path):
    config = configured(tmp_path)
    source = load_configuration(config).sources["orders"]
    assert isinstance(source, JsonDocumentSource)
    assert source.namespace == "pipewhy.json-document.v1:orders"
    assert source.schema.framing == "array"
    assert not source.path.exists()


def test_cli_captures_json_document_and_reopens_offline(tmp_path, capsys):
    config = configured(tmp_path)
    payload = b'[{"amount":1},{"amount":2}]'
    path = tmp_path / "orders.json"
    path.write_bytes(payload)
    status = main(
        [
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            sha256(payload).hexdigest(),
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


def test_unavailable_json_document_is_not_reported_as_empty_success(tmp_path, capsys):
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
    assert "JSON_SOURCE_UNAVAILABLE" in receipt["coverage"]["failures"][0]


@pytest.mark.parametrize(
    "before,after",
    [
        ('kind = "json-document"', 'kind = "auto"'),
        ('framing = "array"', 'framing = "auto"'),
        ('source_id = "orders"', 'source_id = "../bad"'),
        ('type = "int64"', 'type = "object"'),
        ("document_bytes = 4096", "document_bytes = 0"),
        ("decimal_exponent = 100", "unknown = 1"),
    ],
)
def test_invalid_configuration_fails_before_source_access(tmp_path, before, after):
    config = configured(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace(before, after), encoding="utf-8"
    )
    with pytest.raises(ValueError):
        load_configuration(config)
