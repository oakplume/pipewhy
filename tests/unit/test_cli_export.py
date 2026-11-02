import csv
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import shutil

import pytest

from pipewhy.cli import main
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.cli.registry import load_registry
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"
BEFORE, AFTER = "a" * 32, "b" * 32


def captures(tmp_path, version="mutation-v1", source_path=FIXTURES):
    store = LocalSnapshotStore(tmp_path / "store")
    source = SourceConfiguration("local-fixture", source_path)
    scan_fixture(source, store, "baseline-v1", snapshot_id=BEFORE, retain="value")
    scan_fixture(source, store, version, snapshot_id=AFTER, retain="value")
    return store


def export(store, family, *options):
    ids = (AFTER,) if family in ("snapshot", "lineage") else (BEFORE, AFTER)
    extra = []
    if family in ("lineage", "impact") and not any(
        flag in options
        for flag in ("--artifact-id", "--artifact-name", "--artifact-path")
    ):
        extra += ["--artifact-id", "1"]
    if family == "lineage":
        extra.append("--all-depths")
    if family == "incidents" and "--registry-snapshot" not in options:
        extra += ["--incident-window-ns", "100", "--incident-clock", "fixture-clock"]
    return main(["export", family, *ids, "--store", str(store.root), *extra, *options])


@pytest.mark.parametrize(
    "family,primary,identifiers,exit_code",
    [
        ("snapshot", "artifact_id", [0, 1, 2, 3, 4], 0),
        ("diff", "artifact_id", [0, 1, 2, 3, 4], 1),
        ("lineage", "edge_id", [0, 1, 2], 0),
        ("incidents", "incident_id", [0], 1),
        ("impact", "artifact_id", [2, 3, 4], 1),
        ("report", "metric_id", list(range(15)), 1),
    ],
)
def test_export_dispatch_preserves_each_selected_family_and_precise_primary_ids(
    tmp_path, capsys, family, primary, identifiers, exit_code
):
    store = captures(tmp_path)
    assert export(store, family, "--format", "json") == exit_code
    streams = capsys.readouterr()
    assert not streams.err
    document = json.loads(streams.out)
    assert document["family"] == {"incidents": "incident", "report": "integrity"}.get(
        family, family
    )
    assert list(map(int, document["result"]["columns"][primary])) == identifiers
    if family == "incidents":
        assert document["coordination"]["registry"]["persistence"] == "transient"
        assert (
            document["coordination"]["input_summary"]["after"]["snapshot_id"] == AFTER
        )
    assert len(tuple(store.snapshots.iterdir())) == 2


@pytest.mark.parametrize(
    "family", ["snapshot", "diff", "lineage", "incidents", "impact", "report"]
)
def test_csv_companions_reconstruct_json_result_and_keep_coordination_qualifiers(
    tmp_path, capsys, family
):
    store = captures(tmp_path)
    expected_exit = 0 if family in ("snapshot", "lineage") else 1
    assert export(store, family, "--format", "json") == expected_exit
    document = json.loads(capsys.readouterr().out)
    path = tmp_path / "result.csv"
    assert (
        export(store, family, "--format", "csv", "--output", str(path)) == expected_exit
    )
    assert capsys.readouterr() == ("", "")
    raw = path.read_bytes()
    metadata = json.loads(Path(str(path) + ".metadata.json").read_bytes())
    assert metadata["primary"]["sha256"] == sha256(raw).hexdigest()
    rows = list(csv.DictReader(StringIO(raw.decode("utf-8"))))
    columns = {
        column["name"]: (
            [int(row[column["name"]]) for row in rows]
            if column["dtype"] == "uint8"
            else [row[column["name"]] for row in rows]
        )
        for column in metadata["primary"]["columns"]
    }
    assert {**metadata["result"], "columns": columns} == document["result"]
    if family == "incidents":
        assert metadata["coordination"] == document["coordination"]


def test_snapshot_inventory_remains_valid_when_dataset_read_is_unavailable(
    tmp_path, capsys
):
    store = captures(tmp_path, "missing-v1")
    assert export(store, "snapshot", "--format", "json", "--artifact-id", "3") == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["columns"]["artifact_id"] == ["3"]
    assert result["metadata"]["coverage"]["failures"] == ["3:INJECTED_READ_FAILURE"]
    assert export(store, "snapshot", "--format", "text") == 0
    text = capsys.readouterr().out
    assert "parent_id" in text and "fixture" in text and "INJECTED_READ_FAILURE" in text


def test_empty_incident_export_never_erases_missing_source_data_in_json_or_csv(
    tmp_path, capsys
):
    store = captures(tmp_path, "missing-v1")
    assert export(store, "incidents", "--format", "json") == 4
    document = json.loads(capsys.readouterr().out)
    assert document["result"]["total_count"] == "0"
    summary = document["coordination"]["input_summary"]
    assert (
        document["coordination"]["after_metadata"]["coverage"]["returned_records"]
        == "6"
    )
    assert (
        document["coordination"]["before_metadata"]["coverage"]["returned_records"]
        == "8"
    )
    assert summary["after"]["capture_failures"] == ["3:INJECTED_READ_FAILURE"]
    assert summary["columns"]["value"][6] == "3"
    metadata_path = tmp_path / "empty.metadata.json"
    assert (
        export(store, "incidents", "--format", "csv", "--metadata", str(metadata_path))
        == 4
    )
    assert not list(csv.DictReader(StringIO(capsys.readouterr().out)))
    assert (
        json.loads(metadata_path.read_bytes())["coordination"]
        == document["coordination"]
    )


def test_incident_export_saves_only_explicitly_and_repeat_preserves_counts(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert (
        export(store, "incidents", "--format", "json", "--save-registry", "c" * 32) == 1
    )
    context = json.loads(capsys.readouterr().out)["coordination"]
    assert context["registry"]["saved_snapshot_id"] == "c" * 32
    assert load_registry(store.open("c" * 32)).observation_count == 1
    assert (
        export(store, "incidents", "--format", "json", "--registry-snapshot", "c" * 32)
        == 1
    )
    assert (
        json.loads(capsys.readouterr().out)["coordination"]["registry"][
            "observation_count"
        ]
        == "1"
    )
    assert len(tuple(store.snapshots.iterdir())) == 3


def test_incident_name_filter_can_be_known_empty_without_exporting_unrelated_events(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert export(store, "incidents", "--format", "json", "--artifact-name", "A") == 0
    document = json.loads(capsys.readouterr().out)
    assert document["result"]["total_count"] == "0"
    assert document["coordination"]["selection"]["artifact_id"] == "1"
    assert document["coordination"]["registry"]["observation_count"] == "1"


@pytest.mark.parametrize("family", ["incidents", "impact"])
def test_derived_export_refuses_unresolved_name_without_partial_output_or_save(
    tmp_path, capsys, family
):
    store = captures(tmp_path)
    assert export(store, family, "--format", "json", "--artifact-name", "absent") == 3
    streams = capsys.readouterr()
    assert not streams.out and "captured" in streams.err
    assert len(tuple(store.snapshots.iterdir())) == 2


def test_impact_exit_uses_full_relevant_roots_and_reachable_nodes_before_paging(
    tmp_path, capsys
):
    store = captures(tmp_path, "missing-v1")
    assert export(store, "impact", "--format", "json", "--artifact-id", "4") == 0
    assert json.loads(capsys.readouterr().out)["result"]["total_count"] == "0"
    cursor = None
    identifiers = []
    while True:
        assert (
            export(
                store,
                "impact",
                "--format",
                "json",
                "--artifact-id",
                "2",
                "--limit",
                "1",
                *(("--cursor", cursor) if cursor else ()),
            )
            == 4
        )
        result = json.loads(capsys.readouterr().out)["result"]
        identifiers.extend(result["columns"]["artifact_id"])
        cursor = result["next_cursor"]
        if cursor is None:
            break
    assert identifiers == ["3", "4"]


def test_text_and_dot_exports_use_real_renderers_and_global_incident_text_budget(
    tmp_path, capsys
):
    store = captures(tmp_path)
    assert export(store, "lineage", "--format", "dot") == 0
    assert capsys.readouterr().out.startswith("digraph")
    assert export(store, "incidents", "--format", "text", "--ascii") == 1
    text = capsys.readouterr().out
    assert (
        "PIPEWHY INCIDENT" in text
        and 'coordination.registry.persistence = "transient"' in text
    )
    assert (
        export(
            store,
            "incidents",
            "--format",
            "text",
            "--max-output-bytes",
            "1",
            "--save-registry",
            "c" * 32,
        )
        == 3
    )
    assert "max_bytes" in capsys.readouterr().err
    assert not (store.snapshots / ("c" * 32)).exists()


def test_large_string_word_declaration_ids_survive_actual_capture_and_export(
    tmp_path, capsys
):
    directory = tmp_path / "source"
    shutil.copytree(FIXTURES, directory)
    lineage_path = directory / "lineage.json"
    lineage = json.loads(lineage_path.read_bytes())
    edge, evidence, transform = 2**64 - 2, 2**63 + 19, 2**63 + 17
    lineage["edges"]["edge_id"][0] = str(edge)
    lineage["edges"]["evidence_id"][0] = str(evidence)
    lineage["evidence"][0]["evidence_id"] = str(evidence)
    lineage["edges"]["transform_id"][1] = str(transform)
    lineage_path.write_text(json.dumps(lineage), encoding="utf-8")
    transform_path = directory / "transform.json"
    rules = json.loads(transform_path.read_bytes())
    rules["transforms"][0]["transform_id"] = str(transform)
    rules["transforms"][0]["key_field_id"] = "0"
    rules["transforms"][0]["amount_field_id"] = "1"
    transform_path.write_text(json.dumps(rules), encoding="utf-8")
    store = captures(tmp_path, source_path=directory)
    assert export(store, "lineage", "--format", "json") == 0
    result = json.loads(capsys.readouterr().out)["result"]
    assert result["columns"]["edge_id"] == ["1", "2", str(edge)]
    assert str(evidence) in result["columns"]["evidence_id"]
    assert str(transform) in result["columns"]["transform_id"]
    assert export(store, "incidents", "--format", "json") == 1
    document = json.loads(capsys.readouterr().out)
    assert [
        check["edge_id"]
        for check in document["result"]["analysis"]["items"][0]["checks"]
    ] == ["1", "2", str(edge)]
