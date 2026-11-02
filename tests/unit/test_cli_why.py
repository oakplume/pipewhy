from dataclasses import replace
import json
from pathlib import Path

import pytest

from pipewhy.cli import main
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.cli.registry import load_registry, save_registry
from pipewhy.lineage import IncidentPolicy, IncidentRegistry, RankingStatus
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"
BEFORE, AFTER = "a" * 32, "b" * 32


def captures(tmp_path, version="mutation-v1", retain="value"):
    store = LocalSnapshotStore(tmp_path / "store")
    source = SourceConfiguration("local-fixture", FIXTURES)
    scan_fixture(source, store, "baseline-v1", snapshot_id=BEFORE, retain=retain)
    scan_fixture(source, store, version, snapshot_id=AFTER, retain=retain)
    return store


def why(store, *options, after=AFTER):
    policy = (
        ()
        if "--registry-snapshot" in options
        else ("--incident-window-ns", "100", "--incident-clock", "fixture-clock")
    )
    return main(["why", BEFORE, after, "--store", str(store.root), *policy, *options])


@pytest.mark.parametrize(
    "version,retain,exit_code,counts",
    [
        ("baseline-v1", "value", 0, (3, 0, 0, 0)),
        ("baseline-v1", "dataset", 4, (2, 0, 1, 0)),
        ("mutation-v1", "value", 1, (0, 3, 0, 0)),
        ("mutation-v1", "dataset", 4, (0, 2, 1, 0)),
        ("missing-v1", "value", 4, (2, 0, 1, 0)),
        ("missing-v1", "dataset", 4, (2, 0, 1, 0)),
    ],
)
def test_why_preserves_qualified_conditions_data_gaps_and_unknown_operation_timing(
    tmp_path, capsys, version, retain, exit_code, counts
):
    store = captures(tmp_path, version, retain)
    assert why(store, "--format", "json") == exit_code
    streams = capsys.readouterr()
    assert not streams.err
    document = json.loads(streams.out)
    assert document["family"] == "why"
    result = document["result"]
    assert (
        tuple(
            int(result["conditions"][name])
            for name in ("passed", "failed", "unknown", "incomparable")
        )
        == counts
    )
    changed = version == "mutation-v1"
    assert result["scope_candidate_count"] == ("1" if changed else "0")
    assert result["scope_ranking_status"] == int(
        RankingStatus.UNKNOWN if changed else RankingStatus.EMPTY
    )
    assert result["registry"]["observation_count"] == ("1" if changed else "0")
    assert result["registry"]["persistence"] == "transient"
    assert result["registry"]["saved_snapshot_id"] is None
    assert result["comparison"]["after"]["capture_failures"] == (
        ["3:INJECTED_READ_FAILURE"] if version == "missing-v1" else []
    )
    assert [check["edge_id"] for check in result["checks"]] == ["0", "1", "2"]
    assert all(
        check["evidence"]["kind"] == 0 and not check["evidence"]["timing_known"]
        for check in result["checks"]
    )
    assert result["impact"]["columns"]["artifact_id"] == (["3", "4"] if changed else [])
    if changed:
        analysis = result["incidents"]["analysis"]["items"][0]
        assert analysis["candidate"]["artifact_id"] == ["2"]
        assert analysis["timing"]["time_valid"] == ["0"]
        assert analysis["clock_domain"] is None
    assert len(tuple(store.snapshots.iterdir())) == 2


def test_unchanged_selected_artifact_still_explains_its_failed_incident_condition(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert why(store, "--format", "json", "--artifact-name", "A") == 1
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["comparison"]["columns"]["status"] == [0]
    assert result["incidents"]["total_count"] == "0"
    assert result["conditions"]["failed"] == "1"
    assert [check["edge_id"] for check in result["checks"]] == ["0"]
    assert (
        result["checks"][0]["source_id"] == "1"
        and result["checks"][0]["target_id"] == "2"
    )
    assert result["impact"]["columns"]["artifact_id"] == ["2", "3", "4"]
    assert result["scope_candidate_count"] == "1"


def test_condition_prefix_limits_do_not_hide_required_unknowns_or_failed_counts(
    tmp_path, capsys
):
    store = captures(tmp_path, "baseline-v1", "dataset")
    assert why(store, "--format", "json", "--support-limit", "1", "--limit", "1") == 4
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["conditions"]["unknown"] == "1"
    assert len(result["checks"]) == 1 and result["checks"][0]["status"] == 0
    assert result["checks_truncated"] is True and result["check_limit"] == "1"


def test_transient_result_and_registry_identity_are_reproducible_without_publication(
    tmp_path, capsys
):
    store = captures(tmp_path)
    documents = []
    for _ in range(2):
        assert why(store, "--format", "json") == 1
        documents.append(json.loads(capsys.readouterr().out))
    assert documents[0] == documents[1]
    assert len(documents[0]["result"]["registry"]["input_identity"]) == 64
    assert len(tuple(store.snapshots.iterdir())) == 2


def test_explicit_registry_save_reload_and_repeat_preserve_counts_and_old_snapshots(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert why(store, "--format", "json", "--save-registry", "c" * 32) == 1
    first = json.loads(capsys.readouterr().out)["result"]
    original = store.open("c" * 32)
    assert first["registry"]["persistence"] == "saved"
    assert first["registry"]["saved_snapshot_id"] == "c" * 32
    assert load_registry(original).observation_count == 1
    assert (
        why(
            store,
            "--format",
            "json",
            "--registry-snapshot",
            "c" * 32,
            "--save-registry",
            "d" * 32,
        )
        == 1
    )
    repeated = json.loads(capsys.readouterr().out)["result"]
    assert repeated["registry"]["registry_id"] == first["registry"]["registry_id"]
    assert (
        repeated["registry"]["observation_count"]
        == repeated["registry"]["episode_count"]
        == "1"
    )
    assert repeated["registry"]["base_snapshot_id"] == "c" * 32
    assert repeated["registry"]["saved_snapshot_id"] == "d" * 32
    assert store.open("d" * 32).metadata.parent_id == "c" * 32
    assert store.open("c" * 32).metadata == original.metadata
    assert len(tuple(store.snapshots.iterdir())) == 4


def test_loaded_registry_paging_is_stable_and_marks_unopened_historical_analysis(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert why(store, "--format", "json", "--save-registry", "c" * 32) == 1
    capsys.readouterr()
    scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        store,
        "mutation-v1",
        snapshot_id="e" * 32,
        retain="value",
    )
    cursor = None
    identifiers, availability = [], []
    while True:
        assert (
            why(
                store,
                "--format",
                "json",
                "--registry-snapshot",
                "c" * 32,
                "--limit",
                "1",
                *(("--cursor", cursor) if cursor else ()),
                after="e" * 32,
            )
            == 1
        )
        result = json.loads(capsys.readouterr().out)["result"]
        identifiers.extend(result["incidents"]["columns"]["incident_id"])
        availability.append(result["incidents"]["analysis_availability"])
        assert result["analysis_scope"] == "current-capture-pair"
        assert result["registry"]["persistence"] == "derived-unsaved"
        assert result["registry"]["observation_count"] == "2"
        cursor = result["incidents"]["next_cursor"]
        if cursor is None:
            break
    assert identifiers == ["0", "1"] and availability == ["UNAVAILABLE", "AVAILABLE"]
    assert load_registry(store.open("c" * 32)).observation_count == 1
    assert len(tuple(store.snapshots.iterdir())) == 4


@pytest.mark.parametrize(
    "options,reason",
    [
        (["--artifact-id", "99"], "SELECTION_UNAVAILABLE"),
        (["--max-key-bytes", "1"], "KEY_BUDGET_EXCEEDED"),
        (["--max-label-bytes", "1"], "LABEL_BUDGET_EXCEEDED"),
    ],
)
def test_unavailable_projection_remains_explicit_and_does_not_save_registry(
    tmp_path, capsys, options, reason
):
    store = captures(tmp_path)
    assert why(store, "--format", "json", "--save-registry", "c" * 32, *options) == 4
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["availability"] == "UNAVAILABLE" and result["reason"] == reason
    assert result["registry"]["saved_snapshot_id"] is None
    assert not (store.snapshots / ("c" * 32)).exists()
    if reason == "SELECTION_UNAVAILABLE":
        assert result["incidents"] is result["impact"] is result["conditions"] is None


def test_policy_conflict_wrong_registry_and_context_fail_without_false_results(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert why(store, "--format", "json", "--save-registry", "c" * 32) == 1
    capsys.readouterr()
    assert (
        why(
            store,
            "--format",
            "json",
            "--registry-snapshot",
            "c" * 32,
            "--incident-window-ns",
            "200",
            "--incident-clock",
            "fixture-clock",
        )
        == 3
    )
    assert "policy conflicts" in capsys.readouterr().err
    assert why(store, "--format", "json", "--registry-snapshot", BEFORE) == 3
    assert "derived incident registry" in capsys.readouterr().err
    foreign = IncidentRegistry("f" * 32, IncidentPolicy(100, "fixture-clock"))
    save_registry(
        foreign, store, replace(store.open(AFTER).metadata, scope="other"), "d" * 32
    )
    assert why(store, "--format", "json", "--registry-snapshot", "d" * 32) == 3
    streams = capsys.readouterr()
    assert not streams.out and "capture context" in streams.err


def test_text_budget_failure_and_existing_save_id_do_not_overwrite_or_publish(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert why(store, "--max-output-bytes", "1", "--save-registry", "c" * 32) == 3
    streams = capsys.readouterr()
    assert not streams.out and "max_bytes" in streams.err
    assert not (store.snapshots / ("c" * 32)).exists()
    original = store.open(AFTER)
    assert why(store, "--format", "json", "--save-registry", AFTER) == 3
    streams = capsys.readouterr()
    assert not streams.out and "already published" in streams.err
    assert store.open(AFTER).metadata == original.metadata


def test_output_failure_after_explicit_publication_retains_inspectable_registry(
    tmp_path, capsys, monkeypatch
):
    store = captures(tmp_path)

    def denied(*args, **kwargs):
        raise PermissionError("output denied")

    monkeypatch.setattr("pipewhy.cli.why.emit_output", denied)
    assert why(store, "--format", "json", "--save-registry", "c" * 32) == 3
    streams = capsys.readouterr()
    assert not streams.out and "output denied" in streams.err
    assert load_registry(store.open("c" * 32)).observation_count == 1


def test_why_is_offline_and_text_names_current_conditions_and_unknown_timing(
    tmp_path, capsys, monkeypatch
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    store = captures(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("Why connected a source")

    monkeypatch.setattr(LocalFixtureAdapter, "__init__", forbidden)
    assert why(store, "--ascii") == 1
    text = capsys.readouterr().out
    assert "PIPEWHY WHY" in text and "earliest UNKNOWN" in text
    assert "FAIL (1)" in text and 'registry.persistence = "transient"' in text


def test_invalid_clock_is_usage_error_before_store_access(tmp_path, capsys):
    missing = tmp_path / "missing"
    with pytest.raises(SystemExit) as stopped:
        main(
            [
                "why",
                BEFORE,
                AFTER,
                "--store",
                str(missing),
                "--incident-window-ns",
                "100",
                "--incident-clock",
                "\ud800",
            ]
        )
    assert stopped.value.code == 2
    assert "UTF8 text" in capsys.readouterr().err and not missing.exists()


def test_configured_offline_source_is_not_resolved_even_with_file_output(
    tmp_path, capsys, monkeypatch
):
    store = captures(tmp_path)
    offline = tmp_path / "offline-source"
    config = tmp_path / "query.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath="offline-source"\n',
        encoding="utf-8",
    )
    original = Path.resolve

    def no_source_probe(path, *args, **kwargs):
        if path == offline:
            raise AssertionError("Saved query probed the offline source path")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", no_source_probe)
    target = tmp_path / "explanation.json"
    assert (
        main(
            [
                "why",
                BEFORE,
                AFTER,
                "--config",
                str(config),
                "--output",
                str(target),
                "--incident-window-ns",
                "100",
                "--incident-clock",
                "fixture-clock",
                "--format",
                "json",
            ]
        )
        == 1
    )
    assert capsys.readouterr() == ("", "")
    assert json.loads(target.read_bytes())["family"] == "why"
    assert len(tuple(store.snapshots.iterdir())) == 2
