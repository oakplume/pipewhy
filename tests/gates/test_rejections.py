"""Real tool invocations must reject controlled defects outside production source."""

import os
import subprocess
import sys


def test_black_rejects_unformatted_code(tmp_path):
    source = tmp_path / "unformatted.py"
    source.write_text("amount=  5\n", encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "black", "--check", str(source)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1
    assert "would reformat" in result.stderr


def test_ty_rejects_incompatible_assignment(tmp_path):
    source = tmp_path / "invalid_type.py"
    source.write_text('amount: int = "five"\n', encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "ty", "check", str(source)],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "invalid-assignment" in result.stdout + result.stderr


def test_coverage_rejects_unexecuted_module(tmp_path):
    (tmp_path / "untested.py").write_text(
        "def calculate():\n    return 42\n", encoding="utf-8"
    )
    (tmp_path / "execute.py").write_text("import untested\n", encoding="utf-8")
    config = tmp_path / ".coveragerc"
    config.write_text("[run]\nsource = untested\n", encoding="utf-8")
    environment = os.environ.copy()
    environment["COVERAGE_RCFILE"] = str(config)
    environment["COVERAGE_FILE"] = str(tmp_path / ".coverage")
    subprocess.run(
        [sys.executable, "-m", "coverage", "run", "execute.py"],
        cwd=tmp_path,
        env=environment,
        check=True,
    )
    result = subprocess.run(
        [sys.executable, "-m", "coverage", "report", "--fail-under=95"],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 2
    assert "failure" in result.stdout.lower()
