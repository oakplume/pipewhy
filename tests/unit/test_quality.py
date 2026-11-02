import json
import subprocess

import pytest

from tools import quality


@pytest.mark.parametrize("covered,statements", [(95, 100), (100, 100)])
def test_statement_threshold_accepts_exact_or_higher(tmp_path, covered, statements):
    report = tmp_path / "coverage.json"
    report.write_text(
        json.dumps({"totals": {"covered_lines": covered, "num_statements": statements}})
    )
    quality.check_statement_coverage(report)


@pytest.mark.parametrize("covered,statements", [(94, 100), (94999, 100000)])
def test_threshold_never_rounds_up(tmp_path, covered, statements):
    report = tmp_path / "coverage.json"
    report.write_text(
        json.dumps({"totals": {"covered_lines": covered, "num_statements": statements}})
    )
    with pytest.raises(ValueError, match="below 95%"):
        quality.check_statement_coverage(report)


@pytest.mark.parametrize("covered,statements", [(0, 0), (2, 1), (-1, 1), (1.0, 1)])
def test_invalid_or_empty_coverage_fails(tmp_path, covered, statements):
    report = tmp_path / "coverage.json"
    report.write_text(
        json.dumps({"totals": {"covered_lines": covered, "num_statements": statements}})
    )
    with pytest.raises(ValueError, match="valid measured statements"):
        quality.check_statement_coverage(report)


def test_missing_report_is_not_silenced(tmp_path):
    with pytest.raises(FileNotFoundError):
        quality.check_statement_coverage(tmp_path / "missing.json")


@pytest.mark.parametrize("failure_index", range(8))
def test_pipeline_stops_at_first_failure(monkeypatch, failure_index):
    commands = []

    def run(command, *, cwd):
        commands.append(command)
        assert cwd == quality.ROOT
        return subprocess.CompletedProcess(
            command, 7 if len(commands) - 1 == failure_index else 0
        )

    monkeypatch.setattr(quality.subprocess, "run", run)
    assert quality.main() == 7
    assert len(commands) == failure_index + 1


def test_pipeline_checks_statement_totals_after_success(monkeypatch, tmp_path):
    report = tmp_path / "coverage-unit.json"
    report.write_text(
        json.dumps({"totals": {"covered_lines": 100, "num_statements": 100}})
    )
    monkeypatch.setattr(quality, "ROOT", tmp_path)
    commands = []

    def run(command, *, cwd):
        commands.append(command)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(quality.subprocess, "run", run)
    assert quality.main() == 0
    assert [command[2] for command in commands] == [
        "black",
        "ty",
        "deptry",
        "coverage",
        "coverage",
        "coverage",
        "coverage",
        "coverage",
    ]
