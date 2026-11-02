"""Generate factual SVG badges from completed validation reports."""

import argparse
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from genbadge import Badge
from genbadge.utils_coverage import get_coverage_badge, get_coverage_stats
from genbadge.utils_junit import get_tests_badge, get_test_stats


def generate_badges(reports: Path, output: Path, version: str) -> None:
    tests = get_test_stats(str(reports / "junit-unit.xml"))
    coverage = get_coverage_stats(str(reports / "coverage-unit.xml"))
    totals = json.loads((reports / "coverage-unit.json").read_text(encoding="utf-8"))[
        "totals"
    ]
    gates = json.loads((reports / "quality-gates.json").read_text(encoding="utf-8"))
    if tests.failed or tests.errors or tests.success == 0:
        raise ValueError("Test badges require successful executed tests")
    if (
        totals["covered_lines"] * 100 < 95 * totals["num_statements"]
        or totals["percent_covered"] < 95
    ):
        raise ValueError("Coverage badges require both 95% gates")
    if any(
        gates.get(name) != "passed"
        for name in ("black", "ty", "deptry", "unit", "build", "docs")
    ):
        raise ValueError("Build badges require completed quality gates")
    output.mkdir(parents=True, exist_ok=True)
    badges = {
        "tests": get_tests_badge(tests),
        "coverage": get_coverage_badge(coverage),
        "build": Badge("build", "passing", "brightgreen"),
        "black": Badge("Black", "passing", "brightgreen"),
        "typing": Badge("ty", "passing", "brightgreen"),
        "python": Badge("Python", "3.14", "blue"),
        "package": Badge("package", version, "blue"),
        "docs": Badge("docs", "latest", "blue"),
    }
    for name, badge in badges.items():
        badge.write_to(str(output / (name + ".svg")), use_shields=False)
    for path in output.glob("*.svg"):
        ET.parse(path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    generate_badges(args.reports, args.output, args.version)
