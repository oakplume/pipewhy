import csv
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path

import pytest

from pipewhy.cli import main
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"
BEFORE, AFTER = "a" * 32, "b" * 32


def pair(tmp_path, version="mutation-v1", *, retain="dataset"):
    store = LocalSnapshotStore(tmp_path / "store")
    source = SourceConfiguration("local-fixture", FIXTURES)
    scan_fixture(source, store, "baseline-v1", snapshot_id=BEFORE, retain=retain)
    scan_fixture(source, store, version, snapshot_id=AFTER, retain=retain)
    return store.root


def diff(root, *options):
    return main(["diff", BEFORE, AFTER, "--store", str(root), *options])


def lineage(root, *options):
    return main(["lineage", AFTER, "--store", str(root), *options])


@pytest.mark.parametrize(
    "version,expected,exit_code",
    [
        ("baseline-v1", [0, 0, 0, 0, 0], 0),
        ("mutation-v1", [1, 0, 1, 0, 0], 1),
        ("missing-v1", [4, 0, 0, 4, 0], 4),
    ],
)
def test_diff_exit_and_statuses_cover_whole_selected_population_across_pages(
    tmp_path, capsys, version, expected, exit_code
):
    root = pair(tmp_path, version)
    cursor = None
    statuses, identifiers = [], []
    while True:
        assert (
            diff(
                root,
                "--format",
                "json",
                "--limit",
                "1",
                *(("--cursor", cursor) if cursor else ()),
            )
            == exit_code
        )
        streams = capsys.readouterr()
        assert not streams.err
        page = json.loads(streams.out)["result"]
        statuses.extend(map(int, page["columns"]["status"]))
        identifiers.extend(map(int, page["columns"]["artifact_id"]))
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert statuses == expected and identifiers == [0, 1, 2, 3, 4]


@pytest.mark.parametrize(
    "version,selector,exit_code,status",
    [
        ("mutation-v1", ["--artifact-name", "A"], 0, 0),
        ("mutation-v1", ["--artifact-path", '["fixture","B"]'], 1, 1),
        ("missing-v1", ["--artifact-id", "1"], 0, 0),
        ("missing-v1", ["--artifact-id", "3"], 4, 4),
    ],
)
def test_selected_diff_uses_required_selected_data_and_preserves_scope_qualifiers(
    tmp_path, capsys, version, selector, exit_code, status
):
    root = pair(tmp_path, version)
    assert diff(root, "--format", "json", *selector) == exit_code
    page = json.loads(capsys.readouterr().out)["result"]
    assert page["columns"]["status"] == [status]
    assert page["scope_status"] == (4 if version == "missing-v1" else 1)
    assert page["after"]["capture_failures"] == (
        ["3:INJECTED_READ_FAILURE"] if version == "missing-v1" else []
    )


@pytest.mark.parametrize(
    "retain,reason",
    [("dataset", "DETAIL_NOT_RETAINED"), ("value", "COMPARISON_DETAIL_NOT_SUPPLIED")],
)
def test_fine_diff_requests_do_not_relabel_coarse_observations(
    tmp_path, capsys, retain, reason
):
    root = pair(tmp_path, retain=retain)
    assert diff(root, "--format", "json", "--resolution", "value") == 4
    page = json.loads(capsys.readouterr().out)["result"]
    assert page["reason"] == reason and page["total_count"] is None
    assert page["resolution"] == "dataset" and page["requested_resolution"] == "value"


def test_diff_no_match_is_known_empty_and_profile_mismatch_is_unavailable(
    tmp_path, capsys
):
    root = pair(tmp_path)
    assert diff(root, "--format", "json", "--artifact-id", "99") == 0
    page = json.loads(capsys.readouterr().out)["result"]
    assert page["total_count"] == "0" and page["reason"] == "NO_MATCH"
    scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        LocalSnapshotStore(root),
        "baseline-v1",
        snapshot_id="c" * 32,
        profile="logical-v1",
    )
    assert (
        main(["diff", BEFORE, "c" * 32, "--store", str(root), "--format", "json"]) == 4
    )
    assert json.loads(capsys.readouterr().out)["result"]["scope_status"] == 5


@pytest.mark.parametrize(
    "options,edges,nodes,exit_code",
    [
        (["--artifact-id", "1", "--all-depths"], [0, 1, 2], [1, 2, 3, 4], 0),
        (["--artifact-name", "B", "--direction", "reverse"], [0], [1, 2], 0),
        (["--artifact-id", "1", "--depth", "0"], [], [1], 0),
        (["--artifact-id", "1", "--relations", "none"], [], [1], 0),
        (["--artifact-id", "0"], [], [0], 0),
        (["--artifact-id", "99"], [], [], 4),
    ],
)
def test_lineage_reads_saved_declarations_independently_of_failed_dataset_reads(
    tmp_path, capsys, options, edges, nodes, exit_code
):
    root = pair(tmp_path, "missing-v1")
    assert lineage(root, "--format", "json", *options) == exit_code
    page = json.loads(capsys.readouterr().out)["result"]
    assert list(map(int, page["columns"]["edge_id"])) == edges
    assert list(map(int, page["node_ids"])) == nodes
    assert page["names_source"]["coverage"]["failures"] == ["3:INJECTED_READ_FAILURE"]
    assert all(
        item["kind"] == 0 and not item["timing_known"] for item in page["evidence"]
    )


def test_query_only_configuration_never_connects_offline_source(
    tmp_path, capsys, monkeypatch
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    root = pair(tmp_path)
    config = tmp_path / "query.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.offline]\nkind="local-fixture"\npath="unavailable"\n',
        encoding="utf-8",
    )

    def forbidden(*args, **kwargs):
        raise AssertionError("Saved command connected an adapter")

    monkeypatch.setattr(LocalFixtureAdapter, "__init__", forbidden)
    assert (
        main(["diff", BEFORE, AFTER, "--config", str(config), "--format", "json"]) == 1
    )
    assert json.loads(capsys.readouterr().out)["family"] == "diff"
    assert not (tmp_path / "unavailable").exists()
    assert not tuple((root / "staging").iterdir())


def test_missing_store_is_not_created_and_corrupt_capture_has_no_stdout(
    tmp_path, capsys
):
    missing = tmp_path / "missing"
    assert diff(missing, "--format", "json") == 3
    streams = capsys.readouterr()
    assert not streams.out and "does not exist" in streams.err
    assert not missing.exists()
    root = pair(tmp_path)
    file = root / "snapshots" / AFTER / "array-c6_fingerprint_words.bin"
    file.write_bytes(b"corrupt")
    assert diff(root, "--format", "json") == 3
    streams = capsys.readouterr()
    assert not streams.out and "pipewhy:" in streams.err


def test_read_text_dot_and_csv_files_retain_exact_result_metadata(tmp_path, capsys):
    root = pair(tmp_path)
    assert diff(root, "--artifact-id", "2", "--ascii", "--width", "60") == 1
    assert "CHANGED (1)" in capsys.readouterr().out
    assert lineage(root, "--artifact-id", "1", "--all-depths", "--ascii") == 0
    assert "Selected directed edge list" in capsys.readouterr().out
    assert lineage(root, "--artifact-id", "1", "--format", "dot") == 0
    assert capsys.readouterr().out.startswith("digraph")
    output = tmp_path / "diff.csv"
    assert diff(root, "--format", "csv", "--output", str(output)) == 1
    assert capsys.readouterr() == ("", "")
    raw = output.read_bytes()
    companion = json.loads(Path(str(output) + ".metadata.json").read_bytes())
    assert companion["primary"]["sha256"] == sha256(raw).hexdigest()
    assert companion["primary"]["row_count"] == "5"
    rows = list(csv.DictReader(StringIO(raw.decode("utf-8"))))
    assert [row["artifact_id"] for row in rows] == ["0", "1", "2", "3", "4"]
    assert [row["status"] for row in rows] == ["1", "0", "1", "0", "0"]
    metadata = tmp_path / "stdout.metadata.json"
    assert (
        diff(root, "--format", "csv", "--metadata", str(metadata), "--artifact-id", "2")
        == 1
    )
    stdout = capsys.readouterr().out
    assert (
        json.loads(metadata.read_bytes())["primary"]["sha256"]
        == sha256(stdout.encode("utf-8")).hexdigest()
    )


def test_csv_path_collision_protected_companion_and_bad_cursor_fail_before_output(
    tmp_path, capsys
):
    root = pair(tmp_path)
    output = tmp_path / "result.csv"
    assert (
        diff(
            root, "--format", "csv", "--output", str(output), "--metadata", str(output)
        )
        == 3
    )
    assert "distinct paths" in capsys.readouterr().err
    assert not output.exists()
    assert (
        diff(
            root,
            "--format",
            "csv",
            "--output",
            str(output),
            "--metadata",
            str(root / "metadata.json"),
        )
        == 3
    )
    assert "cannot replace" in capsys.readouterr().err
    assert not output.exists()
    with pytest.raises(SystemExit) as stopped:
        diff(root, "--format", "json", "--cursor", "bad")
    assert stopped.value.code == 2
    streams = capsys.readouterr()
    assert not streams.out and "cursor" in streams.err.lower()


def test_same_snapshot_is_comparable_and_label_budget_failure_remains_unavailable(
    tmp_path, capsys
):
    root = pair(tmp_path)
    assert main(["diff", BEFORE, BEFORE, "--store", str(root), "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out)["result"]["columns"]["status"] == [0] * 5
    assert diff(root, "--format", "json", "--max-label-bytes", "1") == 4
    assert (
        json.loads(capsys.readouterr().out)["result"]["reason"]
        == "LABEL_BUDGET_EXCEEDED"
    )


def test_incomplete_discovery_cannot_become_successful_selected_diff(
    tmp_path, capsys, monkeypatch
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    original = LocalFixtureAdapter.discover

    def incomplete(self, *args, **kwargs):
        return original(self, *args, **kwargs)._replace(coverage="PARTIAL")

    monkeypatch.setattr(LocalFixtureAdapter, "discover", incomplete)
    root = pair(tmp_path, "baseline-v1")
    assert diff(root, "--format", "json", "--artifact-id", "1") == 4
    page = json.loads(capsys.readouterr().out)["result"]
    assert page["columns"]["status"] == [0]
    assert page["after"]["discovery_complete"] is False


def test_companion_write_failure_cannot_emit_a_successful_csv_stdout(
    tmp_path, capsys, monkeypatch
):
    root = pair(tmp_path)

    def denied(*args, **kwargs):
        raise PermissionError("metadata write denied")

    monkeypatch.setattr("pipewhy.cli.read.emit_output", denied)
    assert (
        diff(root, "--format", "csv", "--metadata", str(tmp_path / "metadata.json"))
        == 3
    )
    streams = capsys.readouterr()
    assert not streams.out and "metadata write denied" in streams.err
