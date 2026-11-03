import csv
from hashlib import sha256
from io import StringIO
import json

from tests.helpers.cli import invoke


def test_console_jsonl_scans_and_compares_offline(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version = 1\n[store]\npath = "store"\n[sources.events]\nkind = "jsonl"\npath = "events.jsonl"\nsource_id = "events"\n'
        'schema = { format = "pipewhy.jsonl-schema", version = 1, fields = [{ id = 0, name = "id", type = "int64", required = true, nullable = false }, { id = 1, name = "note", type = "text", required = false, nullable = true }] }\n'
        "limits = { source_bytes = 4096, line_bytes = 1024, field_bytes = 256, field_count = 8, batch_records = 2, batch_words = 1024, max_records = 100, number_bytes = 32, decimal_exponent = 100 }\n",
        encoding="utf-8",
    )
    path = tmp_path / "events.jsonl"
    for identifier, payload in (
        ("a" * 32, b'{"id":1}\n'),
        ("b" * 32, b'{"id":1,"note":null}\n'),
    ):
        path.write_bytes(payload)
        result = invoke(
            tmp_path,
            "scan",
            "events",
            "--config",
            str(config),
            "--source-version",
            sha256(payload).hexdigest(),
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
    metadata_path = tmp_path / "diff.metadata.json"
    exported = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        *common,
        "--format",
        "csv",
        "--metadata",
        str(metadata_path),
    )
    assert exported.returncode == 1 and not exported.stderr
    assert (
        json.loads(metadata_path.read_bytes())["primary"]["sha256"]
        == sha256(exported.stdout).hexdigest()
    )
    assert [
        int(row["status"])
        for row in csv.DictReader(StringIO(exported.stdout.decode("utf-8")))
    ] == [1, 1]
