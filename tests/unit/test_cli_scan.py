import json
from pathlib import Path

import pytest

from pipewhy.cli import main
from pipewhy.cli.bundle import load_capture
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.fixture
def configured(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps(FIXTURES.as_posix())
        + "\n",
        encoding="utf-8",
    )
    return config


def scan(configured, version="baseline-v1", *options):
    return main(
        [
            "scan",
            "fixture",
            "--config",
            str(configured),
            "--source-version",
            version,
            *options,
        ]
    )


@pytest.mark.parametrize(
    "version,scope,coverage,returned,exit_code",
    [
        ("baseline-v1", "0", "COMPLETE", "8", 0),
        ("mutation-v1", "0", "COMPLETE", "8", 0),
        ("missing-v1", "0", "PARTIAL", "6", 4),
        ("missing-v1", "3", "UNAVAILABLE", "0", 4),
    ],
)
def test_scan_json_stdout_is_only_the_verified_capture_receipt(
    configured, capsys, version, scope, coverage, returned, exit_code
):
    assert (
        scan(
            configured,
            version,
            "--scope",
            scope,
            "--format",
            "json",
            "--snapshot-id",
            "a" * 32,
            "--retain",
            "value",
        )
        == exit_code
    )
    streams = capsys.readouterr()
    assert not streams.err
    document = json.loads(streams.out)
    receipt = document["result"]
    assert document["family"] == "scan"
    assert receipt["snapshot_id"] == "a" * 32
    assert receipt["coverage"]["status"] == coverage
    assert receipt["coverage"]["returned_records"] == returned
    assert receipt["fingerprint"]["profile_id"] == Profile.STRICT.identity
    reopened = LocalSnapshotStore(configured.parent / "store").open("a" * 32)
    assert receipt == reopened.metadata.to_dict()
    assert load_capture(reopened).snapshot.metadata.source_version == version


def test_scan_text_and_explicit_file_replacement(configured, capsys):
    target = configured.parent / "receipt.txt"
    assert (
        scan(
            configured,
            "baseline-v1",
            "--output",
            str(target),
            "--ascii",
            "--width",
            "40",
        )
        == 0
    )
    assert capsys.readouterr() == ("", "")
    text = target.read_text(encoding="utf-8")
    assert "SCAN RECEIPT" in text and "COMPLETE" in text
    assert all(len(line) <= 40 for line in text.splitlines())
    store = LocalSnapshotStore(configured.parent / "store")
    assert len(tuple(store.snapshots.iterdir())) == 1
    assert scan(configured, "baseline-v1", "--output", str(target)) == 3
    assert "already exists" in capsys.readouterr().err
    assert len(tuple(store.snapshots.iterdir())) == 1
    assert target.read_text(encoding="utf-8") == text
    assert (
        scan(
            configured,
            "baseline-v1",
            "--output",
            str(target),
            "--overwrite",
            "--format",
            "json",
        )
        == 0
    )
    assert capsys.readouterr() == ("", "")
    assert json.loads(target.read_bytes())["family"] == "scan"
    assert len(tuple(store.snapshots.iterdir())) == 2
    assert not list(configured.parent.glob(".pipewhy-*"))


def test_scan_parent_and_explicit_logical_ordered_cpu_options(configured, capsys):
    assert (
        scan(
            configured,
            "baseline-v1",
            "--profile",
            "logical-v1",
            "--mode",
            "ordered",
            "--backend",
            "cpu",
            "--batch-size",
            "1",
            "--snapshot-id",
            "a" * 32,
            "--format",
            "json",
        )
        == 0
    )
    capsys.readouterr()
    assert (
        scan(
            configured,
            "mutation-v1",
            "--profile",
            "logical-v1",
            "--mode",
            "ordered",
            "--backend",
            "cpu",
            "--parent",
            "a" * 32,
            "--snapshot-id",
            "b" * 32,
            "--format",
            "json",
        )
        == 0
    )
    receipt = json.loads(capsys.readouterr().out)["result"]
    assert receipt["parent_id"] == "a" * 32
    assert receipt["fingerprint"]["mode"] == "ordered"
    assert receipt["fingerprint"]["profile_id"] == Profile.LOGICAL.identity


@pytest.mark.parametrize("destination", ["config", "store"])
def test_output_cannot_replace_config_or_store(configured, capsys, destination):
    target = (
        configured
        if destination == "config"
        else configured.parent / "store" / "receipt.json"
    )
    original = configured.read_bytes()
    assert scan(configured, "baseline-v1", "--output", str(target), "--overwrite") == 3
    streams = capsys.readouterr()
    assert not streams.out and "cannot replace" in streams.err
    assert configured.read_bytes() == original
    assert not (configured.parent / "store").exists()


def test_unknown_configured_source_does_not_connect_or_create_store(configured, capsys):
    assert (
        main(
            [
                "scan",
                "unknown",
                "--config",
                str(configured),
                "--source-version",
                "baseline-v1",
            ]
        )
        == 3
    )
    streams = capsys.readouterr()
    assert not streams.out and "Source name" in streams.err
    assert not (configured.parent / "store").exists()


@pytest.mark.parametrize(
    "error",
    [
        OSError("read failed\nno fake success"),
        TypeError("unsupported scalar"),
        KeyError("missing source field"),
        ArithmeticError("bad numeric input"),
    ],
)
def test_operational_source_errors_have_no_receipt_or_published_snapshot(
    configured, capsys, monkeypatch, error
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    def broken_read(*args, **kwargs):
        raise error

    monkeypatch.setattr(LocalFixtureAdapter, "read", broken_read)
    assert scan(configured) == 3
    streams = capsys.readouterr()
    assert not streams.out and streams.err.startswith("pipewhy: ")
    assert streams.err.count("\n") == 1
    assert not tuple((configured.parent / "store" / "snapshots").iterdir())


def test_explicit_cpu_failure_is_reported_without_reference_fallback(
    configured, capsys, monkeypatch
):
    from pipewhy.fingerprint import cpu

    def unavailable(*args, **kwargs):
        raise ImportError("Install the cpu extra")

    monkeypatch.setattr(cpu, "fingerprint_batches", unavailable)
    assert scan(configured, "baseline-v1", "--backend", "cpu") == 3
    assert "cpu extra" in capsys.readouterr().err
    assert not tuple((configured.parent / "store" / "snapshots").iterdir())


def test_render_failure_does_not_rollback_already_published_snapshot(
    configured, capsys
):
    assert (
        scan(
            configured,
            "baseline-v1",
            "--max-output-bytes",
            "1",
            "--snapshot-id",
            "a" * 32,
        )
        == 3
    )
    streams = capsys.readouterr()
    assert not streams.out and "max_bytes" in streams.err
    assert (
        LocalSnapshotStore(configured.parent / "store").open("a" * 32).metadata.coverage
        == "COMPLETE"
    )


def test_invalid_arguments_fail_before_config_access(configured, monkeypatch, capsys):
    def forbidden(*args, **kwargs):
        raise AssertionError("Config opened before argument validation")

    monkeypatch.setattr("pipewhy.cli.load_configuration", forbidden)
    with pytest.raises(SystemExit) as stopped:
        scan(configured, "baseline-v1", "--format", "json", "--ascii")
    assert stopped.value.code == 2
    assert "require text output" in capsys.readouterr().err


def test_incomplete_scan_grammar_has_usage_error_not_operational_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["scan"])
    assert stopped.value.code == 2
    assert "required" in capsys.readouterr().err
