from dataclasses import replace

import pytest

from pipewhy.adapters.enron import EnronConfiguration, reader
from pipewhy.execution import execute_partition, prepare_enron_execution
from pipewhy.execution.results import WorkerResult
from pipewhy.execution.store import persist_plan, persist_source
from pipewhy.fingerprint.records import Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from tests.helpers.enron import ROW, EXPECTED_VALUES, source_fixture

RUN = "c" * 32


def prepared_fixture(tmp_path, **options):
    root = tmp_path / "cache"
    directory = root / ("a" * 40)
    directory.mkdir(parents=True)
    source = source_fixture(directory, [ROW] * 3, shard_sizes=(2, 0, 1))
    (directory / "manifest.json").write_bytes(source.manifest.to_bytes())
    prepared = prepare_enron_execution(
        EnronConfiguration(root, "a" * 40, offline=True), tmp_path / "runs", **options
    )
    return prepared, root


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
def test_all_worker_partitions_equal_independent_sequential_reference(
    tmp_path, backend, mode, profile
):
    prepared, cache = prepared_fixture(
        tmp_path, backend=backend, mode=mode, profile=profile
    )
    expected_record = encode_record(enumerate(EXPECTED_VALUES), profile=profile)
    total = None
    for index, part in enumerate(prepared.plan.partitions):
        result = execute_partition(prepared.directory, cache, RUN, index)
        assert result.status == "COMPLETE"
        state = (
            WorkerResult.from_bytes(result.to_bytes())
            .validate(prepared.plan, RUN)
            .state
        )
        assert state is not None
        total = state if total is None else total.merge(state)
    assert total == fingerprint([expected_record] * 3, prepared.plan.context)
    assert {path.name for path in prepared.directory.iterdir()} == {
        "plan.json",
        "source.json",
    }


def test_partition_reader_rejects_wrong_index_or_expected_count(tmp_path):
    prepared, _ = prepared_fixture(tmp_path)
    for index, count in ((True, 2), (3, 1), (0, True), (0, -1)):
        with pytest.raises(ValueError):
            list(reader.iter_shard_batches(prepared.source, index, count))
    with pytest.raises(reader.EnronReadError) as caught:
        list(reader.iter_shard_batches(prepared.source, 0, 1))
    assert caught.value.reason == "ENRON_PARTITION_COUNT_MISMATCH"


def test_missing_or_corrupt_partition_returns_explicit_failed_envelope(tmp_path):
    prepared, cache = prepared_fixture(tmp_path)
    prepared.source.paths[0].unlink()
    result = execute_partition(prepared.directory, cache, RUN, 0)
    assert result.status == "FAILED"
    assert result.reason == "ENRON_SOURCE_UNAVAILABLE"
    assert result.records_seen == 0 and result.state_words == ()
    assert result.validate(prepared.plan, RUN).state is None


@pytest.mark.parametrize("attempt", [0, True, 3])
def test_attempt_budget_is_not_reset_by_worker_invocation(tmp_path, attempt):
    prepared, cache = prepared_fixture(tmp_path)
    with pytest.raises(ValueError, match="budget"):
        execute_partition(prepared.directory, cache, RUN, 0, attempt=attempt)


@pytest.mark.parametrize(
    "change",
    [
        {"source_namespace": "other"},
        {"source_version": "other"},
        {"artifact_id": 2},
        {"scope": "2"},
    ],
)
def test_source_contract_mismatch_is_rejected_before_processing(tmp_path, change):
    prepared, cache = prepared_fixture(tmp_path)
    changed = replace(prepared.plan, **change)
    directory = persist_plan(tmp_path / "other-runs", changed)
    persist_source(directory, prepared.source.manifest.to_bytes())
    with pytest.raises(ValueError, match="source contract"):
        execute_partition(directory, cache, RUN, 0)


@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("private message must not be serialized"),
        MemoryError("private text"),
    ],
)
def test_backend_failure_has_no_partial_state_or_mail_text(
    tmp_path, monkeypatch, failure
):
    prepared, cache = prepared_fixture(tmp_path, backend="cpu")

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr("pipewhy.execution.worker.cpu.fingerprint_batches", fail)
    result = execute_partition(prepared.directory, cache, RUN, 0)
    assert result.status == "FAILED"
    assert result.state_words == ()
    assert b"private" not in result.to_bytes()
