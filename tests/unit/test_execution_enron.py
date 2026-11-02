from hashlib import sha256

import pytest

from pipewhy.adapters.enron import EnronConfiguration
from pipewhy.execution import load_plan, load_source, prepare_enron_execution
from pipewhy.execution.plan import MAX_PLAN_BYTES
from pipewhy.execution.store import persist_source
from pipewhy.fingerprint.records import Mode
from tests.helpers.enron import ROW, source_fixture


def cache_fixture(tmp_path, *, expected=3):
    root = tmp_path / "cache"
    directory = root / ("a" * 40)
    directory.mkdir(parents=True)
    source = source_fixture(
        directory, [ROW] * 3, shard_sizes=(2, 0, 1), expected=expected
    )
    (directory / "manifest.json").write_bytes(source.manifest.to_bytes())
    return source, EnronConfiguration(root, "a" * 40, offline=True)


@pytest.mark.parametrize("mode", list(Mode))
def test_planner_persists_complete_shard_ranges_and_source_identity(tmp_path, mode):
    source, configuration = cache_fixture(tmp_path)
    prepared = prepare_enron_execution(configuration, tmp_path / "runs", mode=mode)
    plan = prepared.plan
    assert [(part.selector, part.start, part.count) for part in plan.partitions] == [
        ("shard:0", 0, 2),
        ("shard:1", 2, 0),
        ("shard:2", 2, 1),
    ]
    assert plan.expected_records == 3
    assert plan.source_version == source.manifest.revision
    assert plan.source_identity == sha256(source.manifest.to_bytes()).hexdigest()
    assert load_plan(prepared.directory) == plan
    assert load_source(prepared.directory) == source.manifest.to_bytes()
    assert str(configuration.cache) not in plan.to_bytes().decode()
    assert not list(prepared.directory.glob("*.partial"))
    assert (
        prepare_enron_execution(configuration, tmp_path / "runs", mode=mode).plan
        == plan
    )


def test_cache_location_does_not_change_plan_identity(tmp_path):
    source, configuration = cache_fixture(tmp_path)
    first = prepare_enron_execution(configuration, tmp_path / "runs")
    relocated = tmp_path / "relocated-cache" / source.manifest.revision
    relocated.mkdir(parents=True)
    for path in (*source.paths, source.directory / "manifest.json"):
        (relocated / path.name).write_bytes(path.read_bytes())
    second = prepare_enron_execution(
        EnronConfiguration(relocated.parent, source.manifest.revision, offline=True),
        tmp_path / "other-runs",
    )
    assert first.plan == second.plan
    assert first.directory != second.directory


def test_footer_count_mismatch_does_not_publish_plan(tmp_path):
    _, configuration = cache_fixture(tmp_path, expected=4)
    with pytest.raises(ValueError, match="full scope"):
        prepare_enron_execution(configuration, tmp_path / "runs")
    assert not (tmp_path / "runs").exists()


@pytest.mark.parametrize(
    "options", [{"backend": "cuda"}, {"workers": 0}, {"scope": 2}, {"scope": True}]
)
def test_invalid_request_does_not_connect_or_create_run(tmp_path, monkeypatch, options):
    def forbidden(*args, **kwargs):
        pytest.fail("Invalid execution requests must fail before preparing a source")

    monkeypatch.setattr("pipewhy.execution.enron.prepare_source", forbidden)
    with pytest.raises(ValueError):
        prepare_enron_execution(
            EnronConfiguration(tmp_path / "cache", "a" * 40),
            tmp_path / "runs",
            **options,
        )
    assert not (tmp_path / "runs").exists()


def test_source_document_corruption_and_unexpected_payload_are_rejected(tmp_path):
    _, configuration = cache_fixture(tmp_path)
    prepared = prepare_enron_execution(configuration, tmp_path / "runs")
    with pytest.raises(ValueError, match="planned identity"):
        persist_source(prepared.directory, b"different source")
    with pytest.raises(ValueError, match="limit"):
        persist_source(prepared.directory, b" " * (MAX_PLAN_BYTES + 1))
    target = prepared.directory / "source.json"
    original = target.read_bytes()
    target.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="integrity mismatch"):
        load_source(prepared.directory)
    with pytest.raises(ValueError, match="Conflicting"):
        persist_source(prepared.directory, original)
    target.unlink()
    target.mkdir()
    with pytest.raises(ValueError, match="regular file"):
        load_source(prepared.directory)
    with pytest.raises(ValueError, match="regular files"):
        persist_source(prepared.directory, original)


def test_planner_rejects_missing_source_without_creating_run(tmp_path):
    with pytest.raises(FileNotFoundError, match="offline"):
        prepare_enron_execution(
            EnronConfiguration(tmp_path / "cache", "a" * 40, offline=True),
            tmp_path / "runs",
        )
    assert not (tmp_path / "runs").exists()
