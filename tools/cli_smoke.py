"""Qualify an installed console using explicitly supplied external fixture files."""

import argparse
import csv
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory


def _run(console, directory, arguments, expected, *, diagnostic=False):
    result = subprocess.run(
        [str(console), *arguments], cwd=directory, capture_output=True, timeout=120
    )
    if result.returncode != expected:
        raise ValueError(
            f"Installed command {arguments[0]} exited {result.returncode}; expected {expected}: {result.stderr.decode('utf-8', errors='backslashreplace')}"
        )
    if diagnostic:
        if result.stdout or not result.stderr:
            raise ValueError(
                "Failed command must emit diagnostics without result stdout"
            )
    elif result.stderr:
        raise ValueError(
            "Installed command contaminated a valid result with stderr diagnostics"
        )
    return result.stdout


def _json(console, directory, arguments, expected):
    document = json.loads(
        _run(console, directory, [*arguments, "--format", "json"], expected)
    )
    if (
        type(document) is not dict
        or document.get("format") != "pipewhy.result"
        or document.get("version") != "1.0"
    ):
        raise ValueError("Installed command returned an unsupported result envelope")
    return document


def check_workflow(
    console: Path, fixtures: Path, expected_version: str, *, backend: str = "reference"
):
    if backend not in ("reference", "cpu", "cuda", "auto"):
        raise ValueError("Qualification backend must be reference, cpu, cuda or auto")
    fixtures = fixtures.resolve()
    with TemporaryDirectory(prefix="pipewhy-cli-") as temporary:
        directory = Path(temporary)
        config = directory / "pipewhy.toml"
        config.write_text(
            'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
            + json.dumps(fixtures.as_posix())
            + "\n",
            encoding="utf-8",
        )
        if (
            _run(console, directory, ["--version"], 0).decode("utf-8").strip()
            != expected_version
        ):
            raise ValueError(
                "Installed CLI version differs from the built distribution"
            )
        _run(console, directory, ["--help"], 0)
        for identifier, version, returned, coverage, code in (
            ("a" * 32, "baseline-v1", "8", "COMPLETE", 0),
            ("b" * 32, "mutation-v1", "8", "COMPLETE", 0),
            ("c" * 32, "missing-v1", "6", "PARTIAL", 4),
        ):
            receipt = _json(
                console,
                directory,
                [
                    "scan",
                    "fixture",
                    "--config",
                    str(config),
                    "--source-version",
                    version,
                    "--snapshot-id",
                    identifier,
                    "--retain",
                    "value",
                    "--backend",
                    backend,
                ],
                code,
            )["result"]
            if (
                receipt["snapshot_id"] != identifier
                or receipt["coverage"]["returned_records"] != returned
                or receipt["coverage"]["status"] != coverage
            ):
                raise ValueError("Installed capture receipt differs from fixture truth")
        config.rename(directory / "offline-config.toml")
        common = ["--store", str(directory / "store")]
        for identifier, expected, code in (
            ("b" * 32, [1, 0, 1, 0, 0], 1),
            ("c" * 32, [4, 0, 0, 4, 0], 4),
        ):
            comparison = _json(
                console, directory, ["diff", "a" * 32, identifier, *common], code
            )
            if comparison["result"]["columns"]["status"] != expected:
                raise ValueError(
                    "Installed diff disagrees with the independent fixture oracle"
                )
        explanation = _json(
            console,
            directory,
            [
                "why",
                "a" * 32,
                "b" * 32,
                *common,
                "--incident-window-ns",
                "100",
                "--incident-clock",
                "fixture-clock",
                "--save-registry",
                "d" * 32,
            ],
            1,
        )["result"]
        if (
            explanation["registry"]["saved_snapshot_id"] != "d" * 32
            or explanation["conditions"]["failed"] != "3"
        ):
            raise ValueError(
                "Installed why failed qualified conditions or explicit registry save"
            )
        current = explanation["incidents"]["analysis"]["items"][0]
        if (
            current["candidate"]["artifact_id"] != ["2"]
            or current["timing"]["time_valid"] != ["0"]
            or current["clock_domain"] is not None
        ):
            raise ValueError(
                "Installed why changed candidate identity or invented operation timing"
            )
        repeat = _json(
            console,
            directory,
            ["why", "a" * 32, "b" * 32, *common, "--registry-snapshot", "d" * 32],
            1,
        )["result"]
        if (
            repeat["registry"]["observation_count"] != "1"
            or repeat["registry"]["persistence"] != "derived-unsaved"
        ):
            raise ValueError(
                "Installed registry repeat inflated counts or claimed publication"
            )
        exported = {}
        for family, ids, extra, code in (
            ("snapshot", ("b" * 32,), (), 0),
            ("diff", ("a" * 32, "b" * 32), (), 1),
            ("lineage", ("b" * 32,), ("--artifact-id", "1", "--all-depths"), 0),
            ("incidents", ("a" * 32, "b" * 32), ("--registry-snapshot", "d" * 32), 1),
            ("impact", ("a" * 32, "b" * 32), ("--artifact-id", "1"), 1),
            (
                "report",
                ("a" * 32, "b" * 32),
                ("--registry-snapshot", "d" * 32, "--impact-from-id", "1"),
                1,
            ),
        ):
            arguments = ["export", family, *ids, *common, *extra]
            document = _json(console, directory, arguments, code)
            expected_family = {"incidents": "incident", "report": "integrity"}.get(
                family, family
            )
            if (
                document["family"] != expected_family
                or document["result"]["family"] != expected_family
            ):
                raise ValueError("Installed export dispatched the wrong result family")
            primary_id = (
                "edge_id"
                if family == "lineage"
                else (
                    "incident_id"
                    if family == "incidents"
                    else "metric_id" if family == "report" else "artifact_id"
                )
            )
            expected_ids = (
                list(range(15))
                if family == "report"
                else [
                    str(value)
                    for value in (
                        {
                            "snapshot": range(5),
                            "diff": range(5),
                            "lineage": range(3),
                            "incidents": (0,),
                            "impact": (2, 3, 4),
                        }
                    )[family]
                ]
            )
            if document["result"]["columns"][primary_id] != expected_ids:
                raise ValueError("Installed export changed selected fixture identities")
            metadata_path = directory / f"{family}.metadata.json"
            primary = _run(
                console,
                directory,
                [*arguments, "--format", "csv", "--metadata", str(metadata_path)],
                code,
            )
            metadata = json.loads(metadata_path.read_bytes())
            if metadata["primary"]["sha256"] != sha256(primary).hexdigest():
                raise ValueError(
                    "Installed CSV companion does not bind its exact primary bytes"
                )
            rows = list(csv.DictReader(StringIO(primary.decode("utf-8"))))
            columns = {
                column["name"]: [
                    (
                        int(row[column["name"]])
                        if column["dtype"] == "uint8"
                        else row[column["name"]]
                    )
                    for row in rows
                ]
                for column in metadata["primary"]["columns"]
            }
            if {**metadata["result"], "columns": columns} != document[
                "result"
            ] or metadata.get("coordination") != document.get("coordination"):
                raise ValueError(
                    "Installed CSV/JSON selected facts or source qualifiers differ"
                )
            exported[family] = document["result"]["returned_count"]
            if family == "lineage" and (
                document["result"]["columns"]["source_id"] != ["1", "2", "2"]
                or document["result"]["columns"]["target_id"] != ["2", "3", "4"]
                or document["result"]["columns"]["relation_id"] != [0, 1, 0]
            ):
                raise ValueError(
                    "Installed graph export changed the declared fixture topology"
                )
            if family == "report":
                values = document["result"]["columns"]["value"]
                if (values[6], values[10], values[11], values[12], values[13]) != (
                    "4",
                    "1",
                    "1",
                    "3",
                    "1",
                ):
                    raise ValueError(
                        "Installed report confused tested content, incident units or potential impact"
                    )
        _run(
            console,
            directory,
            ["export", "snapshot", "b" * 32, *common, "--format", "dot"],
            2,
            diagnostic=True,
        )
        _run(
            console,
            directory,
            [
                "scan",
                "fixture",
                "--config",
                "missing.toml",
                "--source-version",
                "baseline-v1",
            ],
            3,
            diagnostic=True,
        )
        return {
            "backend": backend,
            "exported_rows": exported,
            "repeat_observation_count": repeat["registry"]["observation_count"],
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("console", type=Path)
    parser.add_argument("fixtures", type=Path)
    parser.add_argument(
        "--backend", choices=("reference", "cpu", "cuda", "auto"), default="reference"
    )
    options = parser.parse_args()
    proof = check_workflow(
        options.console.resolve(),
        options.fixtures,
        options.version,
        backend=options.backend,
    )
    print(json.dumps(proof, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
