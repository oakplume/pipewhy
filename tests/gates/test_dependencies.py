"""Dependency policy is exercised against isolated, deliberately invalid projects."""

import os
import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    "dependencies,source,development,rule",
    [
        ('["black"]', "value = 1\n", "", "DEP002"),
        ("[]", "import definitely_missing_pipewhy_dependency\n", "", "DEP001"),
        (
            "[]",
            "import pytest\n",
            '[tool.poetry.group.dev.dependencies]\npytest = "*"\n',
            "DEP004",
        ),
    ],
)
def test_dependency_audit_rejects_policy_violations(
    tmp_path, dependencies, source, development, rule
):
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "dependency-probe"\nversion = "0.0.0"\ndependencies = '
        + dependencies
        + "\n"
        + development,
        encoding="utf-8",
    )
    (tmp_path / "production.py").write_text(source, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "-m", "deptry", "."],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert rule in result.stdout + result.stderr


def test_pip_check_rejects_missing_runtime_requirement(tmp_path):
    metadata = tmp_path / "broken_requirement_probe-0.0.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(
        "Metadata-Version: 2.4\nName: broken-requirement-probe\nVersion: 0.0.0\n"
        "Requires-Dist: definitely-missing-pipewhy-requirement\n",
        encoding="utf-8",
    )
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(tmp_path)
    result = subprocess.run(
        [sys.executable, "-m", "pip", "check"],
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 1
    assert "definitely-missing-pipewhy-requirement" in result.stdout
