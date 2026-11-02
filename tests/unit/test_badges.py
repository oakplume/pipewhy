import json
from pathlib import Path
import runpy
import sys

from types import ModuleType, SimpleNamespace
from urllib.parse import quote

import pytest

from tools import badges


@pytest.fixture
def badge_reports(tmp_path):
    reports = tmp_path / "reports"
    reports.mkdir()
    (reports / "junit-unit.xml").write_text(
        '<testsuites><testsuite name="unit" tests="2" failures="0" errors="0" skipped="0"><testcase classname="unit" name="first"/><testcase classname="unit" name="second"/></testsuite></testsuites>'
    )
    (reports / "coverage-unit.xml").write_text(
        '<coverage line-rate="0.99" branch-rate="0.98" lines-covered="99" lines-valid="100" branches-covered="98" branches-valid="100" complexity="0"/>'
    )
    (reports / "coverage-unit.json").write_text(
        json.dumps(
            {
                "totals": {
                    "covered_lines": 99,
                    "num_statements": 100,
                    "percent_covered": 98.5,
                }
            }
        )
    )
    (reports / "quality-gates.json").write_text(
        json.dumps(
            {
                name: "passed"
                for name in ("black", "ty", "deptry", "unit", "build", "docs")
            }
        )
    )
    return reports


def test_badges_show_measured_values_and_use_no_network(
    badge_reports, tmp_path, monkeypatch
):
    def online(*args, **kwargs):
        pytest.fail("Badge generation must not contact an external renderer")

    renderer = ModuleType("requests")
    monkeypatch.setattr(renderer, "get", online, raising=False)
    monkeypatch.setattr(renderer, "utils", SimpleNamespace(quote=quote), raising=False)
    monkeypatch.setitem(sys.modules, "requests", renderer)
    output = tmp_path / "badges"
    badges.generate_badges(badge_reports, output, "0.1.0.dev0")
    assert {p.name for p in output.iterdir()} == {
        name + ".svg"
        for name in (
            "tests",
            "coverage",
            "build",
            "black",
            "typing",
            "python",
            "package",
            "docs",
        )
    }
    assert "tests: 2" in (output / "tests.svg").read_text()
    assert "98.50%" in (output / "coverage.svg").read_text()
    assert "3.14" in (output / "python.svg").read_text()


@pytest.mark.parametrize(
    "failure", ["tests", "empty", "coverage", "statements", "build"]
)
def test_failed_or_unmeasured_results_never_emit_passing_badges(
    badge_reports, tmp_path, failure
):
    if failure == "tests":
        (badge_reports / "junit-unit.xml").write_text(
            '<testsuites><testsuite name="unit" tests="1" failures="1" errors="0" skipped="0"><testcase name="failed"><failure>broken behavior</failure></testcase></testsuite></testsuites>'
        )
    elif failure == "empty":
        (badge_reports / "junit-unit.xml").write_text(
            '<testsuites><testsuite name="unit" tests="0" failures="0" errors="0" skipped="0"/></testsuites>'
        )
    elif failure in {"coverage", "statements"}:
        report = {
            "totals": {
                "covered_lines": 94 if failure == "statements" else 99,
                "num_statements": 100,
                "percent_covered": 94 if failure == "coverage" else 99,
            }
        }
        (badge_reports / "coverage-unit.json").write_text(json.dumps(report))
    else:
        (badge_reports / "quality-gates.json").write_text("{}")
    output = tmp_path / "badges"
    with pytest.raises(ValueError):
        badges.generate_badges(badge_reports, output, "0.1.0.dev0")
    assert not output.exists()


def test_badge_command_uses_the_same_report_validation(
    monkeypatch, badge_reports, tmp_path
):
    output = tmp_path / "badges"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "badges.py",
            "--reports",
            str(badge_reports),
            "--output",
            str(output),
            "--version",
            "0.1.0.dev0",
        ],
    )
    runpy.run_path(str(Path(badges.__file__)), run_name="__main__")
    assert "0.1.0.dev0" in (output / "package.svg").read_text()
