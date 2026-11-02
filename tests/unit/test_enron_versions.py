from contextlib import closing
import json

import pytest

from pipewhy.adapters.enron import EnronAdapter, reader
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.cli.config import SourceConfiguration
from pipewhy.compare import compare, Status
from pipewhy.fingerprint.records import Mode
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.enron import ROW, source_fixture

BASE_ROWS = [
    ROW,
    {**ROW, "file_name": "synthetic/002", "body": "Distinct synthetic content"},
]


def cached_version(cache, revision, rows, **kwargs):
    directory = cache / revision
    directory.mkdir(parents=True)
    source = source_fixture(directory, rows, revision=revision, **kwargs)
    (directory / "manifest.json").write_bytes(source.manifest.to_bytes())
    return source


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize(
    "change", ["same", "reordered", "body", "duplicate", "filename", "recipients"]
)
def test_known_version_changes_have_independent_expected_outcomes(
    tmp_path, mode, change
):
    cache = tmp_path / "cache"
    before_source = cached_version(cache, "a" * 40, BASE_ROWS)
    after_rows = list(BASE_ROWS)
    if change == "reordered":
        after_rows.reverse()
    elif change == "body":
        after_rows[0] = {**ROW, "body": "Changed synthetic body"}
    elif change == "duplicate":
        after_rows.append(ROW)
    elif change == "filename":
        after_rows[0] = {**ROW, "file_name": "synthetic/renamed"}
    elif change == "recipients":
        after_rows[0] = {
            **ROW,
            "to": ["β@example.invalid", None, "", "β@example.invalid"],
        }
    after_source = cached_version(
        cache, "b" * 40, after_rows, shard_sizes=(1, len(after_rows) - 1)
    )
    source = SourceConfiguration("enron", cache, offline=True)
    store = LocalSnapshotStore(tmp_path / "store")
    before = load_capture(
        scan_source(source, store, before_source.manifest.revision, mode=mode)
    )
    after = load_capture(
        scan_source(
            source,
            store,
            after_source.manifest.revision,
            mode=mode,
            parent_id=before.snapshot.metadata.snapshot_id,
        )
    )
    result = compare(before.observations, after.observations)
    expected = (
        Status.SAME
        if change == "same" or (change == "reordered" and mode is Mode.MULTISET)
        else Status.CHANGED
    )
    assert result.columns["status"][1] == expected
    assert after.snapshot.metadata.returned_records == len(after_rows)
    assert after.index.graph.context.coverage == "UNKNOWN"
    assert not after.evidence and not after.transforms


@pytest.mark.parametrize(
    "profile,expected",
    [(Profile.STRICT, Status.CHANGED), (Profile.LOGICAL, Status.SAME)],
)
def test_normalization_profile_is_explicit_across_source_versions(
    tmp_path, profile, expected
):
    cache = tmp_path / "cache"
    cached_version(cache, "a" * 40, [ROW])
    cached_version(cache, "b" * 40, [{**ROW, "subject": "é synthetic subject"}])
    source = SourceConfiguration("enron", cache, offline=True)
    store = LocalSnapshotStore(tmp_path / "store")
    before = load_capture(scan_source(source, store, "a" * 40, profile=profile))
    after = load_capture(scan_source(source, store, "b" * 40, profile=profile))
    assert (
        compare(before.observations, after.observations).columns["status"][1]
        == expected
    )


def test_old_cached_revision_remains_readable_and_missing_history_never_falls_back(
    tmp_path, monkeypatch
):
    cache = tmp_path / "cache"
    old = cached_version(cache, "a" * 40, BASE_ROWS)
    cached_version(cache, "b" * 40, [{**ROW, "body": "new content"}])

    def forbidden(*args, **kwargs):
        pytest.fail("Offline pinned historical reads must not contact upstream")

    monkeypatch.setattr("pipewhy.adapters.enron.cache.urlopen", forbidden)
    source = SourceConfiguration("enron", cache, offline=True)
    store = LocalSnapshotStore(tmp_path / "store")
    newer = scan_source(source, store, "b" * 40)
    historical = scan_source(source, store, "a" * 40)
    assert newer.metadata.returned_records == 1
    assert historical.metadata.returned_records == 2
    old.paths[0].unlink()
    with pytest.raises(FileNotFoundError, match="unavailable"):
        scan_source(source, store, "a" * 40)
    assert len(list(store.snapshots.iterdir())) == 2
    assert (
        load_capture(
            store.open(historical.metadata.snapshot_id)
        ).snapshot.metadata.returned_records
        == 2
    )


def test_source_change_failure_compares_as_unknown_instead_of_drift(
    tmp_path, monkeypatch
):
    cache = tmp_path / "cache"
    pinned = cached_version(cache, "a" * 40, BASE_ROWS)
    source = SourceConfiguration("enron", cache, offline=True)
    store = LocalSnapshotStore(tmp_path / "store")
    before = load_capture(scan_source(source, store, pinned.manifest.revision))

    def changing(self, artifact, version, **kwargs):
        with closing(
            reader.iter_record_batches(self.source, record_limit=1)
        ) as batches:
            yield next(batches)
            with self.source.paths[0].open("r+b") as output:
                output.write(b"FAIL")
            yield from batches

    monkeypatch.setattr(EnronAdapter, "read", changing)
    after = load_capture(scan_source(source, store, pinned.manifest.revision))
    assert after.snapshot.metadata.coverage == "UNAVAILABLE"
    assert (
        compare(before.observations, after.observations).columns["status"][1]
        == Status.UNKNOWN
    )
    assert after.snapshot.metadata.returned_records == 0


def test_missing_offline_history_cli_reports_failure_not_an_empty_capture(
    tmp_path, capsys
):
    config = tmp_path / "config.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.mail]\nkind="enron"\npath="missing-cache"\noffline=true\n'
    )
    assert (
        main(
            [
                "scan",
                "mail",
                "--config",
                str(config),
                "--source-version",
                "a" * 40,
                "--format",
                "json",
            ]
        )
        == 3
    )
    captured = capsys.readouterr()
    assert not captured.out
    assert "offline" in captured.err
    assert not list((tmp_path / "store" / "snapshots").iterdir())


@pytest.mark.parametrize("format", ["json", "csv", "text"])
def test_incident_export_keeps_unknown_lineage_and_incomplete_exit(tmp_path, format):
    cache = tmp_path / "cache"
    cached_version(cache, "a" * 40, BASE_ROWS)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(
        SourceConfiguration("enron", cache, offline=True), store, "a" * 40
    )
    identifier = snapshot.metadata.snapshot_id
    output = tmp_path / ("incidents." + format)
    result = main(
        [
            "export",
            "incidents",
            identifier,
            identifier,
            "--store",
            str(store.root),
            "--incident-window-ns",
            "100",
            "--incident-clock",
            "synthetic-policy",
            "--format",
            format,
            "--output",
            str(output),
        ]
    )
    assert result == 4
    if format == "text":
        assert "UPSTREAM_LINEAGE_NOT_PROVIDED" in output.read_text(encoding="utf-8")
    else:
        document = json.loads(
            (
                output if format == "json" else tmp_path / "incidents.csv.metadata.json"
            ).read_bytes()
        )
        assert document["coordination"]["lineage_context"]["coverage"] == "UNKNOWN"
        assert document["coordination"]["lineage_context"]["failures"] == [
            "UPSTREAM_LINEAGE_NOT_PROVIDED"
        ]
        assert document["coordination"]["schema_version"] == "cli-export-context-v2"
