from time import perf_counter

import pytest

from pipewhy.adapters.enron import EnronConfiguration
from pipewhy.execution import (
    AttemptLedger,
    RunJournal,
    execute_partition,
    execute_run,
    prepare_enron_execution,
    publish_execution,
    resume_execution,
)
from pipewhy.fingerprint.records import Mode
from pipewhy.normalize.profiles import Profile
from pipewhy.cli.capture import scan_source
from pipewhy.cli.config import SourceConfiguration
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.enron import ROW, source_fixture
from tests.helpers.execution import crash_first_attempt, hang_worker


def prepare(tmp_path, *, shards=(2, 0, 1), **options):
    cache = tmp_path / "cache"
    directory = cache / ("a" * 40)
    directory.mkdir(parents=True)
    source = source_fixture(directory, [ROW] * 3, shard_sizes=shards)
    (directory / "manifest.json").write_bytes(source.manifest.to_bytes())
    prepared = prepare_enron_execution(
        EnronConfiguration(cache, "a" * 40, offline=True),
        tmp_path / "plans",
        workers=2,
        **options,
    )
    return cache, prepared


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
def test_spawned_supervisor_matches_sequential_source_and_reopens_without_recount(
    tmp_path, mode, profile
):
    cache, prepared = prepare(tmp_path, mode=mode, profile=profile)
    outcome = execute_run(prepared.directory, cache, tmp_path / "runs")
    journal = RunJournal.open(outcome.directory)
    expected = None
    for index in range(3):
        result = execute_partition(prepared.directory, cache, journal.run_id, index)
        state = result.validate(prepared.plan, journal.run_id).state
        assert state is not None
        expected = state if expected is None else expected.merge(state)
    assert outcome.report.complete and outcome.report.state == expected
    assert outcome.report.accepted_records == 3
    parallel = publish_execution(
        outcome.directory, prepared.directory, LocalSnapshotStore(tmp_path / "parallel")
    )
    sequential = scan_source(
        SourceConfiguration("enron", cache, offline=True),
        LocalSnapshotStore(tmp_path / "sequential"),
        "a" * 40,
        mode=mode,
        profile=profile,
    )
    assert parallel.metadata.context == sequential.metadata.context
    assert (
        parallel.arrays["c6_fingerprint_words"]
        == sequential.arrays["c6_fingerprint_words"]
    )
    for name in ("c1_artifact_id", "c1_parent_id", "c1_kind_id", "record_words"):
        assert parallel.arrays[name] == sequential.arrays[name]
    before = tuple(
        path.read_bytes() for path in sorted((outcome.directory / "accepted").iterdir())
    )
    reopened = resume_execution(outcome.directory, prepared.directory, cache)
    after = tuple(
        path.read_bytes() for path in sorted((outcome.directory / "accepted").iterdir())
    )
    assert reopened.report == outcome.report and before == after


def test_killed_worker_retries_under_original_identity_and_budget(tmp_path):
    cache, prepared = prepare(tmp_path)
    outcome = execute_run(
        prepared.directory, cache, tmp_path / "runs", worker=crash_first_attempt
    )
    ledger = AttemptLedger.open(RunJournal.open(outcome.directory))
    assert outcome.report.complete and outcome.report.accepted_records == 3
    assert any(failure.reason == "WORKER_LOST" for failure in ledger.journal.failures())
    assert all(item.attempt <= 2 for item in ledger.reservations())
    assert any(item.attempt == 2 for item in ledger.journal.accepted())


def test_hung_process_is_killed_and_cannot_reset_attempt_budget(tmp_path):
    cache, prepared = prepare(tmp_path, shards=(3,), timeout_ms=5000)
    started = perf_counter()
    outcome = execute_run(
        prepared.directory, cache, tmp_path / "runs", worker=hang_worker
    )
    assert perf_counter() - started < 30
    assert not outcome.report.complete and outcome.report.state is None
    journal = RunJournal.open(outcome.directory)
    assert [item.reason for item in journal.failures()] == ["WORKER_TIMEOUT"] * 2
    assert len(list(cache.glob(f"started-{journal.run_id}-*"))) == 2
    resumed = resume_execution(outcome.directory, prepared.directory, cache)
    assert resumed.report == outcome.report


def test_restart_preserves_accepted_shard_and_consumes_interrupted_reservation(
    tmp_path,
):
    cache, prepared = prepare(tmp_path)
    journal = RunJournal.create(tmp_path / "runs", prepared.plan)
    ledger = AttemptLedger.create(journal)
    ledger.reserve(0)
    ledger.receive(execute_partition(prepared.directory, cache, journal.run_id, 0))
    ledger.reserve(1)
    before = next((journal.directory / "accepted").iterdir()).read_bytes()
    outcome = resume_execution(journal.directory, prepared.directory, cache)
    ledger = AttemptLedger.open(RunJournal.open(journal.directory))
    assert outcome.report.complete and outcome.report.accepted_records == 3
    assert (
        next(
            (journal.directory / "accepted").glob(
                f"{prepared.plan.partition_identity(0)}.json"
            )
        ).read_bytes()
        == before
    )
    assert len(ledger.reservations()) == 4
    assert [item.reason for item in ledger.journal.failures()] == ["WORKER_LOST"]
