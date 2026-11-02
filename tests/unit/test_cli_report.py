import json
from pathlib import Path

import pytest

from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.cli.registry import save_registry
from pipewhy.lineage import (
    IncidentPolicy,
    IncidentRegistry,
    divergence_candidates,
    rank_earliest,
    incident_observations,
)
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"
BEFORE, AFTER = "a" * 32, "b" * 32


def captures(tmp_path, version):
    store = LocalSnapshotStore(tmp_path / "store")
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(
        scan_fixture(source, store, "baseline-v1", snapshot_id=BEFORE)
    )
    after = load_capture(scan_fixture(source, store, version, snapshot_id=AFTER))
    return store, before, after


def report(store, *options):
    return main(
        ["report", "integrity", BEFORE, AFTER, "--store", str(store.root), *options]
    )


def metric_rows(page):
    return {
        int(identifier): (int(value), available)
        for identifier, value, available in zip(
            page["columns"]["metric_id"],
            page["columns"]["value"],
            page["columns"]["available"],
            strict=True,
        )
    }


@pytest.mark.parametrize(
    "version,status_counts,comparable,exit_code",
    [
        ("baseline-v1", [4, 0, 0, 0, 1, 0], 4, 0),
        ("mutation-v1", [3, 1, 0, 0, 1, 0], 4, 1),
        ("missing-v1", [3, 0, 0, 0, 2, 0], 3, 4),
    ],
)
def test_report_direct_counts_coverage_and_optional_unavailable_metrics_are_distinct(
    tmp_path, capsys, version, status_counts, comparable, exit_code
):
    store, _, _ = captures(tmp_path, version)
    assert report(store, "--format", "json") == exit_code
    streams = capsys.readouterr()
    assert not streams.err
    page = json.loads(streams.out)["result"]
    metrics = metric_rows(page)
    assert [metrics[index][0] for index in range(6)] == status_counts
    assert sum(metrics[index][0] for index in range(6)) == 5
    assert metrics[6] == (comparable, 1)
    assert metrics[9] == (5 - comparable, 1)
    assert [metrics[index] for index in range(10, 15)] == [(0, 0)] * 5
    assert page["comparison_scope_row_count"] == "5"
    assert page["metric_units"][10:12] == ["episode", "observation"]


@pytest.mark.parametrize(
    "version,observed,exit_code",
    [("baseline-v1", 0, 0), ("mutation-v1", 1, 1), ("missing-v1", 0, 4)],
)
def test_optional_impact_keeps_potential_exposure_separate_from_observed_change(
    tmp_path, capsys, version, observed, exit_code
):
    store, _, _ = captures(tmp_path, version)
    assert (
        report(
            store, "--format", "json", "--impact-from-id", "1", "--impact-from-id", "1"
        )
        == exit_code
    )
    page = json.loads(capsys.readouterr().out)["result"]
    metrics = metric_rows(page)
    assert metrics[12] == (3, 1)
    assert metrics[13] == (observed, 1)
    assert metrics[14] == (0, 1)
    assert page["impact_scope_start_count"] == "1"
    assert page["impact_start_ids"] == ["1"]
    assert page["impact_graph"]["coverage"] == "COMPLETE_WITHIN_SCOPE"


def test_metric_paging_retains_full_scope_exit_and_cursor_rejects_changed_inputs(
    tmp_path, capsys
):
    store, _, _ = captures(tmp_path, "mutation-v1")
    cursor = None
    identifiers = []
    while True:
        assert (
            report(
                store,
                "--format",
                "json",
                "--limit",
                "2",
                *(("--cursor", cursor) if cursor else ()),
            )
            == 1
        )
        page = json.loads(capsys.readouterr().out)["result"]
        identifiers.extend(map(int, page["columns"]["metric_id"]))
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert identifiers == list(range(15))
    assert report(store, "--format", "json", "--limit", "2") == 1
    cursor = json.loads(capsys.readouterr().out)["result"]["next_cursor"]
    assert (
        report(
            store,
            "--format",
            "json",
            "--limit",
            "2",
            "--cursor",
            cursor,
            "--impact-from-id",
            "1",
        )
        == 3
    )
    streams = capsys.readouterr()
    assert not streams.out and "cursor identity" in streams.err


def test_loaded_registry_counts_only_matching_evidence_and_report_does_not_modify_it(
    tmp_path, capsys
):
    store, before, after = captures(tmp_path, "mutation-v1")
    policy = IncidentPolicy(100, "explicit-clock")
    incoming = incident_observations(
        rank_earliest(
            divergence_candidates(after.index, before.observations, after.observations)
        ),
        policy,
    )
    registry = IncidentRegistry("f" * 32, policy).register(incoming).registry
    saved = save_registry(registry, store, after.snapshot.metadata, "c" * 32)
    for _ in range(2):
        assert report(store, "--format", "json", "--registry-snapshot", "c" * 32) == 1
        page = json.loads(capsys.readouterr().out)["result"]
        metrics = metric_rows(page)
        assert metrics[10] == metrics[11] == (1, 1)
        assert page["registry_id"] == registry.registry_id
    assert store.open("c" * 32).metadata == saved.metadata
    assert len(tuple(store.snapshots.iterdir())) == 3


@pytest.mark.parametrize(
    "options,message",
    [
        (["--registry-snapshot", "f" * 32], "pipewhy:"),
        (["--registry-snapshot", BEFORE], "derived incident registry"),
        (["--impact-from-id", "99"], "outside the captured lineage inventory"),
    ],
)
def test_unreadable_or_invalid_explicit_optional_inputs_are_errors_not_zero_metrics(
    tmp_path, capsys, options, message
):
    store, _, _ = captures(tmp_path, "baseline-v1")
    assert report(store, "--format", "json", *options) == 3
    streams = capsys.readouterr()
    assert not streams.out and message in streams.err


def test_report_text_and_csv_use_shared_qualified_output(tmp_path, capsys):
    store, _, _ = captures(tmp_path, "baseline-v1")
    assert report(store, "--ascii") == 0
    text = capsys.readouterr().out
    assert "PIPEWHY INTEGRITY" in text and "SOURCE_NOT_SUPPLIED" in text
    target = tmp_path / "report.csv"
    assert report(store, "--format", "csv", "--output", str(target)) == 0
    assert capsys.readouterr() == ("", "")
    metadata = json.loads(Path(str(target) + ".metadata.json").read_bytes())
    assert (
        metadata["family"] == "integrity" and metadata["primary"]["row_count"] == "15"
    )
