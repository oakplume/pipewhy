from hashlib import sha256
import json

import pytest

from pipewhy.adapters.jsonl import JsonlSource
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.config import load_configuration
from pipewhy.snapshots import LocalSnapshotStore


def configured(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "store"\n[sources.events]\nkind = "jsonl"\npath = "events.jsonl"\nsource_id = "events"\n'
        'schema = { format = "pipewhy.jsonl-schema", version = 1, fields = [{ id = 0, name = "id", type = "int64", required = true, nullable = false }, { id = 1, name = "note", type = "text", required = false, nullable = true }] }\n'
        "limits = { source_bytes = 4096, line_bytes = 1024, field_bytes = 256, field_count = 8, batch_records = 2, batch_words = 1024, max_records = 100, number_bytes = 32, decimal_exponent = 100 }\n",
        encoding="utf-8",
    )
    return config


def test_configuration_is_explicit_and_offline(tmp_path):
    config = configured(tmp_path)
    source = load_configuration(config).sources["events"]
    assert isinstance(source, JsonlSource)
    assert source.namespace == "pipewhy.jsonl.v1:events"
    assert source.schema.fields[1].required is False
    assert source.schema.fields[1].nullable is True
    assert not source.path.exists()


def test_cli_capture_reopens_without_source(tmp_path, capsys):
    config = configured(tmp_path)
    payload = b'{"id":1,"note":null}\n{"id":2}\n'
    path = tmp_path / "events.jsonl"
    path.write_bytes(payload)
    result = main(
        [
            "scan",
            "events",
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
    assert result == 0
    receipt = json.loads(capsys.readouterr().out)["result"]
    assert receipt["coverage"]["status"] == "COMPLETE"
    path.unlink()
    capture = load_capture(LocalSnapshotStore(tmp_path / "store").open("a" * 32))
    assert capture.snapshot.metadata.returned_records == 2
    assert capture.index.graph.context.coverage == "UNKNOWN"
    assert capture.retained(1) is not None


def test_cli_unavailable_source_is_an_explicit_failed_observation(tmp_path, capsys):
    config = configured(tmp_path)
    result = main(
        [
            "scan",
            "events",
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
    assert result == 4
    receipt = json.loads(capsys.readouterr().out)["result"]
    assert receipt["coverage"]["status"] == "UNAVAILABLE"
    assert "JSONL_SOURCE_UNAVAILABLE" in receipt["coverage"]["failures"][0]


@pytest.mark.parametrize(
    "before,after",
    [
        ('kind = "jsonl"', 'kind = "auto"'),
        ('source_id = "events"', 'source_id = "../bad"'),
        ('type = "int64"', 'type = "array"'),
        ("required = true", "required = 1"),
        ("number_bytes = 32", "number_bytes = 0"),
        ("decimal_exponent = 100", "extra_limit = 1"),
    ],
)
def test_invalid_configuration_fails_before_source_access(tmp_path, before, after):
    config = configured(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace(before, after), encoding="utf-8"
    )
    with pytest.raises(ValueError):
        load_configuration(config)
