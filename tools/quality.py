"""Run fail-closed formatting, typing, dependency and unit-coverage gates."""

import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def check_statement_coverage(report: Path) -> None:
    totals = json.loads(report.read_text(encoding="utf-8"))["totals"]
    statements = totals["num_statements"]
    covered = totals["covered_lines"]
    if (
        not isinstance(statements, int)
        or not isinstance(covered, int)
        or not 0 <= covered <= statements
        or statements == 0
    ):
        raise ValueError("Coverage report must contain valid measured statements")
    if covered * 100 < statements * 95:
        raise ValueError(f"Statement coverage below 95%: {covered}/{statements}")


def main() -> int:
    receipts = ROOT / ".artifacts/quality"
    receipts.mkdir(parents=True, exist_ok=True)
    gates = receipts / "quality-gates.json"
    gates.write_text("{}\n", encoding="utf-8")
    commands = [
        ["black", "--check", "."],
        ["ty", "check", "."],
        ["deptry", "src/pipewhy", "tools"],
        ["coverage", "erase"],
        [
            "coverage",
            "run",
            "-m",
            "pytest",
            "tests/unit",
            "--junitxml=.artifacts/quality/junit-unit.xml",
        ],
        ["coverage", "json", "-o", "coverage-unit.json"],
        ["coverage", "report", "--fail-under=95"],
        ["coverage", "xml", "-o", "coverage-unit.xml"],
    ]
    for command in commands:
        completed = subprocess.run([sys.executable, "-m", *command], cwd=ROOT)
        if completed.returncode:
            return completed.returncode
    check_statement_coverage(ROOT / "coverage-unit.json")
    gates.write_text(
        json.dumps({name: "passed" for name in ("black", "ty", "deptry", "unit")})
        + "\n",
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
