from hashlib import sha256
from io import StringIO
import csv
import json
import platform
import sys

from avro.datafile import DataFileWriter
from avro.io import DatumWriter
from avro.schema import parse
import pytest

from tests.helpers.cli import invoke
from tests.unit.test_avro_configuration import CONFIG
from tests.unit.test_avro_container import WRITER

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_console_scans_avro_and_compares_without_source(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(CONFIG, encoding="utf-8")
    path = tmp_path / "orders.avro"
    for snapshot, value in (("a" * 32, -1), ("b" * 32, 2)):
        with path.open("wb") as stream:
            with DataFileWriter(
                stream, DatumWriter(), parse(json.dumps(WRITER)), codec="null"
            ) as writer:
                writer.append({"id": value, "label": "café"})
        version = sha256(path.read_bytes()).hexdigest()
        result = invoke(
            tmp_path,
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            version,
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
