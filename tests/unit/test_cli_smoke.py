from contextlib import chdir, redirect_stdout, redirect_stderr
from importlib.metadata import version
from io import StringIO
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from pipewhy.cli import main as console_main
from tools import cli_smoke

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


def in_process_console(arguments, *, cwd, capture_output, timeout):
    output, errors = StringIO(), StringIO()
    with chdir(cwd), redirect_stdout(output), redirect_stderr(errors):
        try:
            code = console_main(arguments[1:])
        except SystemExit as stopped:
            if type(stopped.code) is not int:
                raise AssertionError("Console returned a noninteger exit status")
            code = stopped.code
    return subprocess.CompletedProcess(
        arguments,
        code,
        output.getvalue().encode("utf-8"),
        errors.getvalue().encode("utf-8"),
    )


def test_installed_workflow_validator_exercises_real_handlers_with_process_boundary_isolated(
    monkeypatch,
):
    monkeypatch.setattr(cli_smoke.subprocess, "run", in_process_console)
    proof = cli_smoke.check_workflow(
        Path("isolated-console"), FIXTURES, version("pipewhy")
    )
    assert proof == {
        "backend": "reference",
        "exported_rows": {
            "snapshot": "5",
            "diff": "5",
            "lineage": "3",
            "incidents": "1",
            "impact": "3",
            "report": "15",
        },
        "repeat_observation_count": "1",
    }


def test_graph_oracle_rejects_plausible_wrong_topology_with_unchanged_edge_ids(
    tmp_path, monkeypatch
):
    directory = tmp_path / "source"
    shutil.copytree(FIXTURES, directory)
    path = directory / "lineage.json"
    graph = json.loads(path.read_bytes())
    graph["edges"]["relation_id"][1] = 0
    graph["edges"]["transform_id"][1] = str(2**64 - 1)
    path.write_text(json.dumps(graph), encoding="utf-8")
    monkeypatch.setattr(cli_smoke.subprocess, "run", in_process_console)
    with pytest.raises(ValueError, match="declared fixture topology"):
        cli_smoke.check_workflow(
            Path("isolated-console"), directory, version("pipewhy")
        )


@pytest.mark.parametrize(
    "fault,message",
    [
        ("version", "CLI version"),
        ("capture", "capture receipt"),
        ("comparison", "independent fixture oracle"),
        ("candidate", "candidate identity"),
        ("repeat", "repeat inflated"),
        ("family", "wrong result family"),
        ("checksum", "exact primary bytes"),
        ("metadata", "selected facts"),
    ],
)
def test_plausible_distribution_regressions_fail_the_workflow_gate(
    monkeypatch, fault, message
):
    def faulty(arguments, **kwargs):
        result = in_process_console(arguments, **kwargs)
        if fault == "version" and arguments[1] == "--version":
            return subprocess.CompletedProcess(arguments, 0, b"9999\n", b"")
        if (
            "--format" in arguments
            and arguments[arguments.index("--format") + 1] == "json"
        ):
            document = json.loads(result.stdout)
            if fault == "capture" and arguments[1] == "scan":
                document["result"]["coverage"]["returned_records"] = "0"
            if fault == "comparison" and arguments[1] == "diff":
                document["result"]["columns"]["status"][0] = 0
            if fault == "candidate" and arguments[1] == "why":
                document["result"]["incidents"]["analysis"]["items"][0]["candidate"][
                    "artifact_id"
                ] = ["3"]
            if (
                fault == "repeat"
                and arguments[1] == "why"
                and "--registry-snapshot" in arguments
            ):
                document["result"]["registry"]["observation_count"] = "2"
            if fault == "family" and arguments[1:3] == ["export", "snapshot"]:
                document["family"] = "diff"
            result = subprocess.CompletedProcess(
                arguments,
                result.returncode,
                json.dumps(document).encode("utf-8"),
                result.stderr,
            )
        if "--metadata" in arguments and fault in ("checksum", "metadata"):
            path = Path(arguments[arguments.index("--metadata") + 1])
            document = json.loads(path.read_bytes())
            if fault == "checksum":
                document["primary"]["sha256"] = "0" * 64
            else:
                document["result"]["query_id"] = "0" * 64
            path.write_text(json.dumps(document), encoding="utf-8")
        return result

    monkeypatch.setattr(cli_smoke.subprocess, "run", faulty)
    with pytest.raises(ValueError, match=message):
        cli_smoke.check_workflow(Path("isolated-console"), FIXTURES, version("pipewhy"))


@pytest.mark.parametrize(
    "code,stdout,stderr,diagnostic,message",
    [
        (9, b"", b"dependency failure", False, "exited 9"),
        (0, b"{}", b"logging noise", False, "contaminated"),
        (2, b"partial", b"usage", True, "without result stdout"),
        (2, b"", b"", True, "diagnostics"),
    ],
)
def test_process_exit_and_stream_failures_are_not_masked(
    tmp_path, monkeypatch, code, stdout, stderr, diagnostic, message
):
    monkeypatch.setattr(
        cli_smoke.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess([], code, stdout, stderr),
    )
    with pytest.raises(ValueError, match=message):
        cli_smoke._run(
            Path("console"),
            tmp_path,
            ["operation"],
            2 if diagnostic else 0,
            diagnostic=diagnostic,
        )


@pytest.mark.parametrize(
    "document",
    [
        [],
        {"format": "other", "version": "1.0"},
        {"format": "pipewhy.result", "version": "2.0"},
    ],
)
def test_wrong_result_envelopes_fail_before_interpreting_data(
    tmp_path, monkeypatch, document
):
    monkeypatch.setattr(
        cli_smoke.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(
            [], 0, json.dumps(document).encode(), b""
        ),
    )
    with pytest.raises(ValueError, match="unsupported result envelope"):
        cli_smoke._json(Path("console"), tmp_path, ["operation"], 0)


def test_backend_and_main_arguments_are_explicit_and_proof_is_machine_readable(
    tmp_path, monkeypatch, capsys
):
    with pytest.raises(ValueError, match="backend"):
        cli_smoke.check_workflow(tmp_path / "console", FIXTURES, "1", backend="tpu")
    calls = []

    def checked(console, fixtures, expected_version, *, backend):
        calls.append((console, fixtures, expected_version, backend))
        return {"backend": backend}

    monkeypatch.setattr(cli_smoke, "check_workflow", checked)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "cli_smoke",
            "1",
            str(tmp_path / "console"),
            str(FIXTURES),
            "--backend",
            "cpu",
        ],
    )
    assert cli_smoke.main() == 0
    assert json.loads(capsys.readouterr().out) == {"backend": "cpu"}
    assert calls == [((tmp_path / "console").resolve(), FIXTURES, "1", "cpu")]
