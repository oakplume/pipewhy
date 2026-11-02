from contextlib import closing, contextmanager
import json

import pytest
import pyarrow as pa

from pipewhy.adapters.enron import EnronAdapter, reader
from pipewhy.adapters.enron.source import LINEAGE_FAILURE, NAMESPACE
from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.cli.config import SourceConfiguration, load_configuration
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json
from tests.helpers.enron import ROW, EXPECTED_VALUES, SCHEMA, source_fixture


def configured_source(tmp_path, rows=None, *, schema=SCHEMA):
    cache = tmp_path / "cache"
    directory = cache / ("a" * 40)
    directory.mkdir(parents=True)
    source = source_fixture(
        directory, [ROW] * 3 if rows is None else rows, schema=schema
    )
    (directory / "manifest.json").write_bytes(source.manifest.to_bytes())
    return (
        SourceConfiguration("enron", cache, offline=True),
        LocalSnapshotStore(tmp_path / "store"),
        source,
    )


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_enron_capture_matches_independent_reference(
    tmp_path, backend, mode, profile, retain
):
    source, store, pinned = configured_source(tmp_path)
    snapshot = scan_source(
        source,
        store,
        pinned.manifest.revision,
        backend=backend,
        mode=mode,
        profile=profile,
        retain=retain,
    )
    bundle = load_capture(snapshot)
    assert snapshot.metadata.source_namespace == NAMESPACE
    assert snapshot.metadata.coverage == "COMPLETE"
    assert snapshot.metadata.expected_records == snapshot.metadata.returned_records == 3
    context = FingerprintContext(reader.RECORD_SCHEMA_ID, profile.identity, mode)
    expected = fingerprint(
        [encode_record(enumerate(EXPECTED_VALUES), profile=profile)] * 3, context
    )
    assert bundle.observations._state(bundle.observations._position(1)) == expected
    assert bundle.index.graph.context.coverage == "UNKNOWN"
    assert bundle.index.graph.context.failures == (LINEAGE_FAILURE,)
    assert not bundle.evidence and not bundle.transforms
    assert bundle.backend == backend
    retained = bundle.retained(1)
    assert (retained is not None) is (retain == "value")
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    assert control["source_manifest"] == json.loads(pinned.manifest.to_bytes())


def test_saved_results_are_independent_of_source_and_arrow(tmp_path, monkeypatch):
    source, store, pinned = configured_source(tmp_path)
    snapshot = scan_source(source, store, pinned.manifest.revision, retain="value")
    pinned.paths[0].unlink()

    def forbidden(*args, **kwargs):
        pytest.fail(
            "Offline saved results must not prepare/read the source or import Arrow"
        )

    monkeypatch.setattr(reader, "_arrow", forbidden)
    monkeypatch.setattr("pipewhy.cli.capture.prepare_source", forbidden)
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    assert bundle.snapshot.metadata.returned_records == 3
    assert bundle.index.graph.context.failures == (LINEAGE_FAILURE,)
    assert bundle.retained(1) is not None


def test_dataset_scope_uses_same_identity_and_fingerprint(tmp_path):
    source, store, pinned = configured_source(tmp_path)
    root = load_capture(scan_source(source, store, pinned.manifest.revision))
    dataset = load_capture(
        scan_source(source, store, pinned.manifest.revision, scope=1)
    )
    assert list(dataset.catalog.columns["artifact_id"]) == [1]
    assert root.observations._state(1) == dataset.observations._state(0)


def test_failed_midstream_read_discards_partial_state_and_retention(
    tmp_path, monkeypatch
):
    source, store, pinned = configured_source(tmp_path)

    def changed_read(self, artifact_id, version, **kwargs):
        with closing(
            reader.iter_record_batches(self.source, record_limit=1)
        ) as batches:
            yield next(batches)
            with self.source.paths[0].open("r+b") as output:
                output.write(b"FAIL")
            yield from batches

    monkeypatch.setattr(EnronAdapter, "read", changed_read)
    snapshot = scan_source(source, store, pinned.manifest.revision, retain="value")
    bundle = load_capture(snapshot)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.expected_records == 3
    assert snapshot.metadata.returned_records == 0
    assert "records_seen=3" in snapshot.metadata.failures[0]
    assert "INTEGRITY" in snapshot.metadata.failures[0]
    assert not any(
        len(snapshot.arrays["record_" + name])
        for name in ("artifact_id", "words", "offsets", "lengths")
    )
    assert not snapshot.arrays["c6_fingerprint_words"]
    assert bundle.retained(1) is None


def test_backend_failure_closes_active_source_generator(tmp_path, monkeypatch):
    source, store, pinned = configured_source(tmp_path)
    active = set()
    original = reader.verified_file

    @contextmanager
    def tracked(path, expected):
        with original(path, expected) as handle:
            active.add(path)
            try:
                yield handle
            finally:
                active.remove(path)

    def read(self, artifact_id, version, **kwargs):
        return reader.iter_record_batches(self.source, record_limit=1)

    def fail(batches, context):
        next(iter(batches))
        assert active
        raise RuntimeError("backend processing failed")

    monkeypatch.setattr(reader, "verified_file", tracked)
    monkeypatch.setattr(EnronAdapter, "read", read)
    monkeypatch.setattr("pipewhy.cli.capture.cpu_backend.fingerprint_batches", fail)
    with pytest.raises(RuntimeError, match="backend processing failed"):
        scan_source(source, store, pinned.manifest.revision, backend="cpu")
    assert not active
    assert not list(store.snapshots.iterdir())


def test_configuration_load_is_pure_and_validates_options(tmp_path, monkeypatch):
    path = tmp_path / "pipewhy.toml"
    path.write_text(
        'schema_version=1\n[store]\npath="snapshots"\n[sources.mail]\nkind="enron"\npath="cache"\noffline=true\nsource_limit=1024\nmetadata_limit=512\n'
    )
    config = load_configuration(path)
    assert config.sources["mail"] == SourceConfiguration(
        "enron", tmp_path / "cache", True, 1024, 512
    )
    assert not config.store.exists() and not config.sources["mail"].path.exists()


@pytest.mark.parametrize(
    "extra",
    [
        "offline=1",
        "source_limit=0",
        "metadata_limit=true",
        'token="do-not-log-this-secret"',
    ],
)
def test_invalid_source_configuration_is_actionable_without_secret_values(
    tmp_path, extra
):
    path = tmp_path / "pipewhy.toml"
    path.write_text(
        'schema_version=1\n[store]\npath="snapshots"\n[sources.mail]\nkind="enron"\npath="cache"\n'
        + extra
        + "\n"
    )
    with pytest.raises(ValueError) as caught:
        load_configuration(path)
    assert "do-not-log-this-secret" not in str(caught.value)


def test_cli_scan_and_offline_lineage(tmp_path, capsys):
    source, store, pinned = configured_source(tmp_path)
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.mail]\nkind="enron"\npath="cache"\noffline=true\n'
    )
    identifier = "1" * 32
    assert (
        main(
            [
                "scan",
                "mail",
                "--config",
                str(config),
                "--source-version",
                pinned.manifest.revision,
                "--snapshot-id",
                identifier,
                "--format",
                "json",
            ]
        )
        == 0
    )
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["result"]["coverage"]["returned_records"] == "3"
    pinned.paths[0].unlink()
    result = main(
        [
            "lineage",
            identifier,
            "--store",
            str(store.root),
            "--artifact-id",
            "1",
            "--all-depths",
            "--format",
            "json",
        ]
    )
    assert result == 4
    output = json.loads(capsys.readouterr().out)
    assert LINEAGE_FAILURE in json.dumps(output)


@pytest.mark.parametrize(
    "changes",
    [
        {"lineage_failures": []},
        {"lineage_coverage": "COMPLETE_WITHIN_SCOPE"},
        {"source_manifest": {}},
        {"format": "unsupported"},
    ],
)
def test_saved_enron_policy_cannot_silently_change(tmp_path, changes):
    source, store, pinned = configured_source(tmp_path)
    snapshot = scan_source(source, store, pinned.manifest.revision)
    control = json.loads(bytes(snapshot.arrays["capture_metadata"]))
    control.update(changes)
    altered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "capture_metadata": memoryview(canonical_json(control)),
        }
    )
    with pytest.raises(ValueError):
        load_capture(altered)


def test_permission_failure_is_preserved_in_saved_manifest(tmp_path, monkeypatch):
    source, store, pinned = configured_source(tmp_path)

    def denied(*args, **kwargs):
        raise PermissionError("source denied access")

    monkeypatch.setattr(reader, "verified_file", denied)
    snapshot = scan_source(source, store, pinned.manifest.revision)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.returned_records == 0
    assert snapshot.metadata.failures == ("1:ENRON_PERMISSION_DENIED;records_seen=0",)
    assert (
        load_capture(store.open(snapshot.metadata.snapshot_id)).snapshot.metadata
        == snapshot.metadata
    )


def test_schema_failure_is_not_empty_complete_data(tmp_path):
    schema = SCHEMA.set(6, pa.field("date", pa.timestamp("ms", tz="UTC")))
    source, store, pinned = configured_source(tmp_path, schema=schema)
    snapshot = scan_source(source, store, pinned.manifest.revision)
    assert snapshot.metadata.coverage == "UNAVAILABLE"
    assert snapshot.metadata.expected_records == 3
    assert snapshot.metadata.returned_records == 0
    assert snapshot.metadata.failures == (
        "1:UNSUPPORTED_ENRON_ARROW_SCHEMA;records_seen=0",
    )
    load_capture(snapshot)


@pytest.mark.parametrize(
    "changed",
    [
        {"source_version": "b" * 40},
        {"source_namespace": "different"},
        {"source_consistency": "unverified"},
        {"scope": "2"},
    ],
)
def test_saved_source_provenance_cannot_disagree_with_manifest(tmp_path, changed):
    from dataclasses import replace

    source, store, pinned = configured_source(tmp_path)
    snapshot = scan_source(source, store, pinned.manifest.revision)
    with pytest.raises(ValueError, match="identities"):
        load_capture(snapshot._replace(metadata=replace(snapshot.metadata, **changed)))


def test_enron_capture_rejects_invented_lineage_payload(tmp_path):
    source, store, pinned = configured_source(tmp_path)
    snapshot = scan_source(source, store, pinned.manifest.revision)
    declarations = {
        "evidence": [
            {"evidence_id": "1", "kind": "declared-copy", "description": "invented"}
        ],
        "transforms": [],
    }
    altered = snapshot._replace(
        arrays={
            **snapshot.arrays,
            "declarations": memoryview(canonical_json(declarations)),
        }
    )
    with pytest.raises(ValueError, match="cannot invent"):
        load_capture(altered)
