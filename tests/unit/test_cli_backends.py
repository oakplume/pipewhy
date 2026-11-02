import json
from pathlib import Path

import pytest

from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.cli.parser import parse_command
from pipewhy.fingerprint import cpu, cuda, dispatch
from pipewhy.fingerprint.records import Mode
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures/local"


@pytest.mark.parametrize("backend", ["cuda", "auto"])
def test_scan_parser_accepts_cuda_and_auto_backend_controls(backend):
    parsed = parse_command(
        [
            "scan",
            "fixture",
            "--config",
            "cfg",
            "--source-version",
            "baseline-v1",
            "--backend",
            backend,
        ]
    )
    assert parsed.backend == backend


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("batch_size", [1, 7])
def test_cuda_capture_routes_real_simulated_kernels_and_reopens_identical_c3_arrays(
    simulation, tmp_path, profile, mode, batch_size
):
    source = SourceConfiguration("local-fixture", FIXTURES)
    expected = scan_fixture(
        source,
        LocalSnapshotStore(tmp_path / "reference"),
        "baseline-v1",
        profile=profile,
        mode=mode,
        batch_size=batch_size,
        retain="value",
    )
    store = LocalSnapshotStore(tmp_path / "cuda")
    captured = scan_fixture(
        source,
        store,
        "baseline-v1",
        backend="cuda",
        profile=profile,
        mode=mode,
        batch_size=batch_size,
        retain="value",
    )
    assert captured.metadata.context == expected.metadata.context
    assert captured.metadata.expected_records == captured.metadata.returned_records == 8
    for name in (
        "c6_fingerprint_words",
        "c6_fingerprint_offset",
        "c6_fingerprint_length",
        "record_words",
        "record_offsets",
        "record_lengths",
        "record_artifact_id",
    ):
        assert captured.arrays[name].tolist() == expected.arrays[name].tolist()
    assert load_capture(store.open(captured.metadata.snapshot_id)).backend == "cuda"


@pytest.mark.parametrize("installed,expected", [(False, "reference"), (True, "cpu")])
def test_auto_host_capture_records_resolved_backend_without_touching_cuda(
    tmp_path, monkeypatch, installed, expected
):
    monkeypatch.setattr(
        dispatch, "find_spec", lambda name: object() if installed else None
    )

    def forbidden(*arguments, **options):
        raise AssertionError("Host auto touched CUDA")

    monkeypatch.setattr(cuda, "fingerprint_batches_from_host", forbidden)
    store = LocalSnapshotStore(tmp_path)
    captured = scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        store,
        "baseline-v1",
        backend="auto",
    )
    assert load_capture(captured).backend == expected


def test_auto_reports_installed_cpu_failure_without_reference_fallback(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(dispatch, "find_spec", lambda name: object())

    def broken(*arguments, **options):
        raise ImportError("installed CPU binary is broken")

    monkeypatch.setattr(cpu, "fingerprint_batches", broken)
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(ImportError, match="CPU binary is broken"):
        scan_fixture(
            SourceConfiguration("local-fixture", FIXTURES),
            store,
            "baseline-v1",
            backend="auto",
        )
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())


@pytest.mark.parametrize("version,scope", [("baseline-v1", 0), ("missing-v1", 3)])
def test_unavailable_explicit_cuda_is_reported_even_when_no_records_can_be_read(
    tmp_path, monkeypatch, capsys, version, scope
):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps(FIXTURES.as_posix())
        + "\n",
        encoding="utf-8",
    )

    def unavailable(*arguments, **options):
        raise RuntimeError("CUDA driver is unavailable: NO_DEVICE")

    monkeypatch.setattr(cuda, "fingerprint_batches_from_host", unavailable)
    result = main(
        [
            "scan",
            "fixture",
            "--config",
            str(config),
            "--source-version",
            version,
            "--scope",
            str(scope),
            "--backend",
            "cuda",
            "--format",
            "json",
        ]
    )
    streams = capsys.readouterr()
    assert result == 3 and not streams.out and "NO_DEVICE" in streams.err
    store = LocalSnapshotStore(tmp_path / "store")
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())


def test_cuda_failure_after_a_completed_dataset_never_publishes_partial_capture(
    simulation, monkeypatch, tmp_path
):
    original = cuda.fingerprint_batches_from_host
    calls = 0

    def broken(batches, *arguments, **options):
        nonlocal calls
        calls += 1
        if calls == 3:
            raise RuntimeError("second dataset GPU launch failed")
        return original(batches, *arguments, **options)

    monkeypatch.setattr(cuda, "fingerprint_batches_from_host", broken)
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(RuntimeError, match="second dataset GPU launch failed"):
        scan_fixture(
            SourceConfiguration("local-fixture", FIXTURES),
            store,
            "baseline-v1",
            backend="cuda",
        )
    assert calls == 3
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())


def test_cuda_capture_readback_and_report_never_contact_gpu_execution(
    simulation, monkeypatch, tmp_path, capsys
):
    store = LocalSnapshotStore(tmp_path)
    captured = scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        store,
        "baseline-v1",
        backend="cuda",
    )

    def forbidden(*arguments, **options):
        raise AssertionError("Historical GPU capture contacted execution backend")

    monkeypatch.setattr(cuda, "_runtime", forbidden)
    monkeypatch.setattr(cuda, "fingerprint_batches_from_host", forbidden)
    assert load_capture(store.open(captured.metadata.snapshot_id)).backend == "cuda"
    assert (
        main(
            [
                "report",
                "integrity",
                captured.metadata.snapshot_id,
                captured.metadata.snapshot_id,
                "--store",
                str(store.root),
                "--format",
                "json",
            ]
        )
        == 0
    )
    streams = capsys.readouterr()
    assert not streams.err and json.loads(streams.out)["family"] == "integrity"
