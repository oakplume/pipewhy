from hashlib import sha256
from io import StringIO
import csv
import json

from tests.helpers.cli import invoke

CONFIG = """schema_version = 1
[store]
path = "store"
[sources.orders]
kind = "tsv"
path = "orders.tsv"
source_id = "orders"
schema = { format = "pipewhy.tsv-schema", version = 1, encoding = "utf-8", fields = [{ id = 0, name = "id", type = "int64", nullable = false, null_markers = [] }, { id = 1, name = "label", type = "text", nullable = true, null_markers = ["NULL"] }] }
limits = { source_bytes = 4096, record_bytes = 1024, field_bytes = 256, field_count = 16, batch_records = 2, batch_words = 1024, max_records = 100 }
"""


def test_console_scans_tsv_compares_and_exports_offline(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(CONFIG, encoding="utf-8")
    path = tmp_path / "orders.tsv"
    for snapshot, value in (("a" * 32, b"-1"), ("b" * 32, b"2")):
        payload = b"id\tlabel\n" + value + b'\t"value\tinside"\n'
        path.write_bytes(payload)
        result = invoke(
            tmp_path,
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            sha256(payload).hexdigest(),
            "--snapshot-id",
            snapshot,
            "--retain",
            "value",
            "--format",
            "json",
        )
        assert result.returncode == 0 and not result.stderr
        assert json.loads(result.stdout)["result"]["coverage"]["status"] == "COMPLETE"
    path.unlink()
    config.unlink()
    options = ["--store", str(tmp_path / "store"), "--format", "json"]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *options)
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *options)
    assert same.returncode == 0 and not same.stderr
    assert json.loads(same.stdout)["result"]["columns"]["status"] == [0, 0]
    metadata = tmp_path / "diff.metadata.json"
    exported = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        "--store",
        str(tmp_path / "store"),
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
