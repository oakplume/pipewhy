from hashlib import sha256
from io import StringIO
import csv
import json
import platform
import sys

import pytest

from tests.helpers.cli import invoke
from tests.unit.test_xml_configuration import CONFIG

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_console_xml_scans_compares_and_exports_offline(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(CONFIG, encoding="utf-8")
    path = tmp_path / "orders.xml"
    for identifier, value in (("a" * 32, 1), ("b" * 32, 2)):
        data = f'<root xmlns="urn:x"><row id="{value}"/></root>'.encode()
        path.write_bytes(data)
        result = invoke(
            tmp_path,
            "scan",
            "orders",
            "--config",
            str(config),
            "--source-version",
            sha256(data).hexdigest(),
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
    options = ["--store", str(tmp_path / "store"), "--format", "json"]
    changed = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *options)
    assert changed.returncode == 1 and not changed.stderr
    assert json.loads(changed.stdout)["result"]["columns"]["status"] == [1, 1]
    same = invoke(tmp_path, "diff", "a" * 32, "a" * 32, *options)
    assert same.returncode == 0 and not same.stderr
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
