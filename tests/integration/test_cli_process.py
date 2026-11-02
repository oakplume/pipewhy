import json
import csv
from hashlib import sha256
from io import StringIO
from pathlib import Path

import pytest

from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.mark.parametrize(
    "version,scope,coverage,returned,exit_code",
    [
        ("baseline-v1", "0", "COMPLETE", "8", 0),
        ("missing-v1", "0", "PARTIAL", "6", 4),
        ("missing-v1", "3", "UNAVAILABLE", "0", 4),
    ],
)
def test_console_scan_machine_receipt_and_exit_agree_with_published_capture(
    tmp_path, version, scope, coverage, returned, exit_code
):
    config = tmp_path / "配置.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps(FIXTURES.as_posix())
        + "\n",
        encoding="utf-8",
    )
    result = invoke(
        tmp_path,
        "scan",
        "fixture",
        "--config",
        str(config),
        "--source-version",
        version,
        "--scope",
        scope,
        "--snapshot-id",
        "a" * 32,
        "--format",
        "json",
    )
    assert result.returncode == exit_code
    assert not result.stderr
    receipt = json.loads(result.stdout.decode("utf-8"))["result"]
    assert receipt["coverage"]["status"] == coverage
    assert receipt["coverage"]["returned_records"] == returned
    captured = LocalSnapshotStore(tmp_path / "store").open("a" * 32)
    assert receipt == captured.metadata.to_dict()
    assert captured.arrays["c6_fingerprint_length"].tolist() == (
        [0, 8, 8, 0, 8]
        if scope == "0" and version == "missing-v1"
        else [0] if scope == "3" else [0, 8, 8, 8, 8]
    )


def test_console_bad_arguments_and_offline_config_have_distinct_nonzero_exits(tmp_path):
    usage = invoke(
        tmp_path,
        "scan",
        "fixture",
        "--config",
        "missing.toml",
        "--source-version",
        "baseline-v1",
        "--format",
        "json",
        "--ascii",
    )
    assert usage.returncode == 2 and not usage.stdout
    assert b"require text output" in usage.stderr
    offline = invoke(
        tmp_path,
        "scan",
        "fixture",
        "--config",
        "missing.toml",
        "--source-version",
        "baseline-v1",
        "--format",
        "json",
    )
    assert offline.returncode == 3 and not offline.stdout
    assert offline.stderr.startswith(b"pipewhy: ")
    assert not (tmp_path / "store").exists()


@pytest.mark.parametrize(
    "version,expected_exit,expected_status",
    [("mutation-v1", 1, [1, 0, 1, 0, 0]), ("missing-v1", 4, [4, 0, 0, 4, 0])],
)
def test_console_capture_then_offline_diff_lineage_and_csv_keep_machine_output_clean(
    tmp_path, version, expected_exit, expected_status
):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps(FIXTURES.as_posix())
        + "\n",
        encoding="utf-8",
    )
    for identifier, selected_version in (
        ("a" * 32, "baseline-v1"),
        ("b" * 32, version),
    ):
        captured = invoke(
            tmp_path,
            "scan",
            "fixture",
            "--config",
            str(config),
            "--source-version",
            selected_version,
            "--retain",
            "value",
            "--snapshot-id",
            identifier,
            "--format",
            "json",
        )
        assert captured.returncode == (4 if selected_version == "missing-v1" else 0)
        assert not captured.stderr and json.loads(captured.stdout)["family"] == "scan"
    config.rename(tmp_path / "offline-config.toml")
    common = ["--store", str(tmp_path / "store")]
    compared = invoke(tmp_path, "diff", "a" * 32, "b" * 32, *common, "--format", "json")
    assert compared.returncode == expected_exit and not compared.stderr
    assert json.loads(compared.stdout)["result"]["columns"]["status"] == expected_status
    graph = invoke(
        tmp_path,
        "lineage",
        "b" * 32,
        *common,
        "--artifact-id",
        "1",
        "--all-depths",
        "--format",
        "json",
    )
    assert graph.returncode == 0 and not graph.stderr
    assert json.loads(graph.stdout)["result"]["columns"]["edge_id"] == ["0", "1", "2"]
    companion = tmp_path / "diff.metadata.json"
    exported = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        *common,
        "--format",
        "csv",
        "--metadata",
        str(companion),
    )
    assert exported.returncode == expected_exit and not exported.stderr
    metadata = json.loads(companion.read_bytes())
    assert metadata["primary"]["sha256"] == sha256(exported.stdout).hexdigest()
    rows = list(csv.DictReader(StringIO(exported.stdout.decode("utf-8"))))
    assert [int(row["status"]) for row in rows] == expected_status
    report = invoke(
        tmp_path,
        "report",
        "integrity",
        "a" * 32,
        "b" * 32,
        *common,
        "--impact-from-id",
        "1",
        "--format",
        "json",
    )
    assert report.returncode == expected_exit and not report.stderr
    summary = json.loads(report.stdout)["result"]
    metrics = dict(
        zip(
            map(int, summary["columns"]["metric_id"]),
            map(int, summary["columns"]["value"]),
            strict=True,
        )
    )
    assert metrics[12] == 3 and metrics[13] == (1 if version == "mutation-v1" else 0)
    assert metrics[6] == (4 if version == "mutation-v1" else 3)
    explained = invoke(
        tmp_path,
        "why",
        "a" * 32,
        "b" * 32,
        *common,
        "--incident-window-ns",
        "100",
        "--incident-clock",
        "fixture-clock",
        "--save-registry",
        "c" * 32,
        "--format",
        "json",
    )
    assert explained.returncode == expected_exit and not explained.stderr
    explanation = json.loads(explained.stdout)["result"]
    expected_count = "1" if version == "mutation-v1" else "0"
    assert explanation["registry"]["persistence"] == "saved"
    assert explanation["registry"]["saved_snapshot_id"] == "c" * 32
    assert explanation["registry"]["observation_count"] == expected_count
    assert [check["status"] for check in explanation["checks"]] == (
        [1, 1, 1] if version == "mutation-v1" else [0, 2, 0]
    )
    repeated = invoke(
        tmp_path,
        "why",
        "a" * 32,
        "b" * 32,
        *common,
        "--registry-snapshot",
        "c" * 32,
        "--format",
        "json",
    )
    assert repeated.returncode == expected_exit and not repeated.stderr
    repeated_result = json.loads(repeated.stdout)["result"]
    assert repeated_result["registry"]["observation_count"] == expected_count
    assert repeated_result["registry"]["persistence"] == "derived-unsaved"
    counted = invoke(
        tmp_path,
        "report",
        "integrity",
        "a" * 32,
        "b" * 32,
        *common,
        "--registry-snapshot",
        "c" * 32,
        "--format",
        "json",
    )
    assert counted.returncode == expected_exit and not counted.stderr
    counts = json.loads(counted.stdout)["result"]["columns"]
    assert counts["value"][10] == counts["value"][11] == expected_count
    families = (
        ("snapshot", ("b" * 32,), 0, ()),
        ("diff", ("a" * 32, "b" * 32), expected_exit, ()),
        ("lineage", ("b" * 32,), 0, ("--artifact-id", "1", "--all-depths")),
        (
            "incidents",
            ("a" * 32, "b" * 32),
            expected_exit,
            ("--registry-snapshot", "c" * 32),
        ),
        ("impact", ("a" * 32, "b" * 32), expected_exit, ("--artifact-id", "1")),
        (
            "report",
            ("a" * 32, "b" * 32),
            expected_exit,
            ("--registry-snapshot", "c" * 32),
        ),
    )
    for family, identifiers, expected_code, extra in families:
        delivered = invoke(
            tmp_path,
            "export",
            family,
            *identifiers,
            *common,
            *extra,
            "--format",
            "json",
        )
        assert delivered.returncode == expected_code and not delivered.stderr
        payload = json.loads(delivered.stdout)
        assert payload["family"] == {
            "incidents": "incident",
            "report": "integrity",
        }.get(family, family)
        if family == "incidents":
            assert payload["coordination"]["after_metadata"]["coverage"][
                "returned_records"
            ] == ("8" if version == "mutation-v1" else "6")
            assert (
                payload["coordination"]["registry"]["observation_count"]
                == expected_count
            )
    incident_metadata = tmp_path / "incidents.metadata.json"
    incident_csv = invoke(
        tmp_path,
        "export",
        "incidents",
        "a" * 32,
        "b" * 32,
        *common,
        "--registry-snapshot",
        "c" * 32,
        "--format",
        "csv",
        "--metadata",
        str(incident_metadata),
    )
    assert incident_csv.returncode == expected_exit and not incident_csv.stderr
    incident_companion = json.loads(incident_metadata.read_bytes())
    assert (
        incident_companion["primary"]["sha256"]
        == sha256(incident_csv.stdout).hexdigest()
    )
    assert (
        incident_companion["coordination"]["registry"]["persistence"]
        == "derived-unsaved"
    )
