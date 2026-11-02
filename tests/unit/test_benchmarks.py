from array import array
from dataclasses import replace
import json
from types import SimpleNamespace

import pytest

from pipewhy.fingerprint.cuda import CudaResult, TransferCounts
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.records import EncodedRecord
from pipewhy.snapshots import SnapshotMetadata
from pipewhy.snapshots.store import Snapshot
from tools import benchmarks


def reference_batch(words, offsets, lengths, context):
    records = [
        EncodedRecord(
            context.profile_id, array("Q", memoryview(words)[offset : offset + length])
        )
        for offset, length in zip(memoryview(offsets), memoryview(lengths), strict=True)
    ]
    return fingerprint(records, context)


def test_measure_retains_result_and_uses_elapsed_monotonic_time(monkeypatch):
    ticks = iter((10, 13))
    monkeypatch.setattr(benchmarks, "perf_counter", lambda: next(ticks))
    assert benchmarks.measure(lambda: "completed") == ("completed", 3)


def test_measure_does_not_turn_an_operation_error_into_timing_success():
    def unavailable():
        raise OSError("benchmark input unavailable")

    with pytest.raises(OSError, match="input unavailable"):
        benchmarks.measure(unavailable)


def test_component_workload_checks_all_backend_calls_and_records_profile_sizes(
    monkeypatch,
):
    calls = []

    def cpu(words, offsets, lengths, context):
        calls.append(("cpu", context.profile_id))
        return reference_batch(words, offsets, lengths, context)

    def cuda(batch, context):
        calls.append(("cuda", context.profile_id))
        return CudaResult(
            reference_batch(batch.words, batch.offsets, batch.lengths, context),
            TransferCounts(len(batch.words) * 8, 32, len(batch.words) * 8 + 32),
        )

    monkeypatch.setattr(benchmarks.cpu, "fingerprint_batch", cpu)
    monkeypatch.setattr(benchmarks.cuda, "fingerprint_batch_from_host", cuda)
    monkeypatch.setattr(
        benchmarks, "cuda_stages", lambda *args: {"probe": "qualified separately"}
    )
    result = benchmarks.components()
    reports = result["reports"]
    assert isinstance(reports, list)
    assert all(isinstance(report, dict) for report in reports)
    assert result["limits_frozen"] is False
    assert result["workload"] == "mixed-10000-v1"
    assert len(calls) == 16
    assert [report["records"] for report in reports] == [10000, 10000]
    assert [report["profile"] for report in reports] == ["strict-v1", "logical-v1"]
    assert reports[0]["c2_bytes"] > reports[1]["c2_bytes"] > 0
    assert all(
        len(report["cpu_warm_seconds"]) == len(report["cuda_warm_seconds"]) == 3
        for report in reports
    )
    assert all(report["device_to_host_bytes"] == 32 for report in reports)


def pipeline_fixture(
    tmp_path, monkeypatch, *, complete=True, wrong_state=False, bad_cli=False
):
    context = FingerprintContext("a" * 64)
    state = FingerprintState.from_words(context, array("Q", benchmarks.EXPECTED_WORDS))
    if wrong_state:
        state = replace(state, total=(state.total + 1) % 2**256)
    metadata = SnapshotMetadata(
        "b" * 32,
        "benchmark-test",
        benchmarks.REVISION,
        "verified-immutable-git-revision",
        "0",
        1,
        2,
        context,
        "dataset",
        "COMPLETE",
        517401,
        517401,
    )
    snapshot = Snapshot(metadata, {"record_words": memoryview(array("Q"))})
    calls = []

    def prepare(configuration, root, **policy):
        assert configuration.offline and configuration.revision == benchmarks.REVISION
        assert policy == {"backend": "cpu", "workers": 3, "batch_size": 128}
        calls.append("plan")
        return SimpleNamespace(
            directory=tmp_path / "plan", plan=SimpleNamespace(identity="c" * 64)
        )

    def execute(*args):
        calls.append("execute")
        return SimpleNamespace(
            directory=tmp_path / "run",
            report=SimpleNamespace(
                complete=complete, accepted_records=517401, state=state
            ),
        )

    def publish(*args):
        calls.append("publish")
        return snapshot

    def cli(arguments):
        calls.append(tuple(arguments[:2]))
        print(json.dumps({"reason": "UPSTREAM_LINEAGE_NOT_PROVIDED"}))
        return 1 if bad_cli else (4 if arguments[:2] == ["export", "lineage"] else 0)

    monkeypatch.setattr(benchmarks, "prepare_enron_execution", prepare)
    monkeypatch.setattr(benchmarks, "execute_run", execute)
    monkeypatch.setattr(benchmarks, "publish_execution", publish)
    monkeypatch.setattr(benchmarks.LocalSnapshotStore, "open", lambda *args: snapshot)
    monkeypatch.setattr(
        benchmarks,
        "load_capture",
        lambda *args: SimpleNamespace(
            index=SimpleNamespace(
                graph=SimpleNamespace(context=SimpleNamespace(coverage="UNKNOWN"))
            )
        ),
    )
    monkeypatch.setattr(benchmarks, "cli", cli)
    return calls


def test_pipeline_records_full_workload_stages_and_explicit_lineage_exit(
    tmp_path, monkeypatch
):
    calls = pipeline_fixture(tmp_path, monkeypatch)
    result = benchmarks.full_pipeline(tmp_path / "area")
    assert result["records"] == 517401 and result["limits_frozen"] is False
    assert result["fingerprint_words"] == benchmarks.EXPECTED_WORDS
    commands = result["commands"]
    assert isinstance(commands, list)
    assert [item["exit_code"] for item in commands] == [0, 0, 4]
    assert calls[:3] == ["plan", "execute", "publish"] and len(calls) == 6
    elapsed = result["pipeline_seconds"]
    assert isinstance(elapsed, float)
    durations = []
    for name in (
        "planning_seconds",
        "execution_seconds",
        "publication_seconds",
        "reopen_seconds",
    ):
        duration = result[name]
        assert isinstance(duration, float) and duration >= 0
        durations.append(duration)
    assert elapsed >= sum(durations)


@pytest.mark.parametrize("options", [{"complete": False}, {"wrong_state": True}])
def test_incomplete_or_wrong_fingerprint_trial_cannot_reach_publication(
    tmp_path, monkeypatch, options
):
    calls = pipeline_fixture(tmp_path, monkeypatch, **options)
    with pytest.raises(RuntimeError):
        benchmarks.full_pipeline(tmp_path / "area")
    assert calls == ["plan", "execute"]


def test_failed_cli_trial_cannot_be_reported_as_completed_pipeline(
    tmp_path, monkeypatch
):
    pipeline_fixture(tmp_path, monkeypatch, bad_cli=True)
    with pytest.raises(RuntimeError, match="report/export failed"):
        benchmarks.full_pipeline(tmp_path / "area")


@pytest.mark.parametrize("workload", ["components", "pipeline"])
def test_main_writes_trial_without_freezing_limits(
    tmp_path, monkeypatch, capsys, workload
):
    target = tmp_path / "result.json"
    expected = {"workload": "trial-fixture", "limits_frozen": False}
    monkeypatch.setattr(benchmarks, "components", lambda: expected)
    monkeypatch.setattr(benchmarks, "full_pipeline", lambda area: expected)
    arguments = ["benchmarks", workload, "--output", str(target)]
    if workload == "pipeline":
        arguments += ["--area", str(tmp_path / "area")]
    monkeypatch.setattr("sys.argv", arguments)
    benchmarks.main()
    assert json.loads(target.read_text()) == expected
    assert json.loads(capsys.readouterr().out) == {
        "workload": "trial-fixture",
        "parity": "passed",
    }


@pytest.mark.parametrize(
    "arguments", [["pipeline"], ["components", "--area", "unused"]]
)
def test_invalid_workload_paths_fail_before_measurement(
    tmp_path, monkeypatch, arguments
):
    target = tmp_path / "result.json"
    monkeypatch.setattr("sys.argv", ["benchmarks", *arguments, "--output", str(target)])
    with pytest.raises(SystemExit) as error:
        benchmarks.main()
    assert error.value.code == 2 and not target.exists()
