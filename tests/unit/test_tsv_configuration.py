from hashlib import sha256
import json

import pytest

from pipewhy.adapters.tsv import TsvSource
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.config import load_configuration
from pipewhy.snapshots import LocalSnapshotStore


def configuration(
    tmp_path, *, source_kind="tsv", source_id="orders", field_type="int64"
):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "snapshots"\n'
        f'[sources.orders]\nkind = "{source_kind}"\npath = "orders.tsv"\nsource_id = "{source_id}"\n'
        'schema = { format = "pipewhy.tsv-schema", version = 1, encoding = "utf-8", fields = '
        f'[{{ id = 0, name = "amount", type = "{field_type}", nullable = false, null_markers = [] }}] }}\n'
        "limits = { source_bytes = 4096, record_bytes = 1024, field_bytes = 256, field_count = 16, batch_records = 2, batch_words = 1024, max_records = 100 }\n",
        encoding="utf-8",
    )
    return config


def test_tsv_configuration_is_explicit_and_does_not_read_source(tmp_path):
    config = configuration(tmp_path)
    source = load_configuration(config).sources["orders"]
    assert isinstance(source, TsvSource)
    assert source.path == tmp_path / "orders.tsv"
    assert source.namespace == "pipewhy.tsv.v1:orders"
    assert source.schema.fields[0].kind == "int64"
    assert not source.path.exists()


def test_cli_tsv_scan_captures_and_reopens_offline(tmp_path, capsys):
    config = configuration(tmp_path)
    payload = b"amount\n2\n3\n"
    path = tmp_path / "orders.tsv"
    path.write_bytes(payload)
    version = sha256(payload).hexdigest()
    status = main(
        [
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            version,
            "--snapshot-id",
            "a" * 32,
            "--retain",
            "value",
            "--format",
            "json",
        ]
    )
    assert status == 0
    receipt = json.loads(capsys.readouterr().out)["result"]
    assert receipt["coverage"]["status"] == "COMPLETE"
    path.unlink()
    bundle = load_capture(LocalSnapshotStore(tmp_path / "snapshots").open("a" * 32))
    assert bundle.snapshot.metadata.returned_records == 2
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.retained(1) is not None


@pytest.mark.parametrize(
    "options",
    [
        {"source_kind": "automatic"},
        {"source_id": "../bad"},
        {"field_type": "unsupported"},
    ],
)
def test_invalid_or_implicit_configuration_is_rejected(tmp_path, options):
    with pytest.raises(ValueError):
        load_configuration(configuration(tmp_path, **options))


def test_cli_reports_unavailable_tsv_as_failed_capture(tmp_path, capsys):
    config = configuration(tmp_path)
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
    assert "TSV_SOURCE_UNAVAILABLE" in receipt["coverage"]["failures"][0]


@pytest.mark.parametrize(
    "before,after",
    [
        ("source_bytes = 4096", "source_bytes = 0"),
        ("field_count = 16, ", ""),
        ('encoding = "utf-8"', 'encoding = "latin-1"'),
        ("version = 1, encoding", "version = 2, encoding"),
    ],
)
def test_invalid_schema_or_limits_fail_during_configuration(tmp_path, before, after):
    config = configuration(tmp_path)
    config.write_text(
        config.read_text(encoding="utf-8").replace(before, after), encoding="utf-8"
    )
    with pytest.raises(ValueError):
        load_configuration(config)
