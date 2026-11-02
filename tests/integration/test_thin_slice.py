from array import array
from hashlib import blake2b, sha256
import base64
import csv
from io import StringIO
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

import pytest

from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.fingerprint.cpu import fingerprint_batch, fingerprint_batches
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.normalize.batches import RecordBatch
from tests.helpers.cli import invoke

FIXTURES = Path(__file__).parents[1] / "fixtures"
ORACLE = json.loads((FIXTURES / "thin_slice_oracle.json").read_bytes())


def test_literal_oracle_has_independent_record_digest_and_pinned_source_inputs():
    descriptor = (
        b"pipewhy.fingerprint\0blake2b-sum256-v1\0wire=1\0record=c2-v1"
        b"\0digest=32\0sum=mod2^256\0count=uint64\0ordered=global-position"
    )
    profile = b"pipewhy.normalization\0wire=1\0profile=strict-v1\0unicode=none"
    schema = b"C4: field 0=uint64 row_id; field 1=int cents or decimal dollars"
    context = ORACLE["context"]
    assert sha256(descriptor).hexdigest() == context["algorithm_id"]
    assert sha256(profile).hexdigest() == context["profile_id"]
    assert sha256(schema).hexdigest() == context["schema_id"]
    for filename, checksum in ORACLE["fixture_sha256"].items():
        contents = (FIXTURES / "local" / filename).read_text(encoding="utf-8")
        assert sha256(contents.encode("utf-8")).hexdigest() == checksum
    header = (
        descriptor + b"\0" + sha256(profile).digest() + sha256(schema).digest() + b"\0"
    )
    for group in ORACLE["groups"].values():
        contributions = [
            int.from_bytes(
                blake2b(
                    header
                    + b"".join(int(word).to_bytes(8, "little") for word in record),
                    digest_size=32,
                    person=b"PipeWhyRecordV1",
                ).digest(),
                "little",
            )
            for record in group["records"]
        ]
        total = sum(contributions) % (1 << 256)
        state = [1, 0, (1 << 64) - 1, len(contributions)] + [
            (total >> (64 * limb)) & ((1 << 64) - 1) for limb in range(4)
        ]
        assert list(map(str, state)) == group["fingerprint_words"]


def _assert_capture(snapshot, expected):
    metadata = snapshot.metadata.to_dict()
    assert metadata["coverage"] == {
        "status": expected["coverage"],
        "expected_records": expected["expected_records"],
        "returned_records": expected["returned_records"],
        "failures": (
            ["3:INJECTED_READ_FAILURE"] if expected["coverage"] == "PARTIAL" else []
        ),
    }
    for name, value in ORACLE["context"].items():
        assert metadata["fingerprint"][name] == value
    arrays = snapshot.arrays
    assert arrays["c1_artifact_id"].tolist() == [0, 1, 2, 3, 4]
    for artifact, group_name in expected["groups"].items():
        row = int(artifact)
        start, length = (
            arrays["c6_fingerprint_offset"][row],
            arrays["c6_fingerprint_length"][row],
        )
        actual = list(map(str, arrays["c6_fingerprint_words"][start : start + length]))
        if group_name is None:
            assert actual == [] and arrays["c6_observation_status"][row] == 2
            continue
        group = ORACLE["groups"][group_name]
        assert actual == group["fingerprint_words"]
        records = []
        for owner, offset, count in zip(
            arrays["record_artifact_id"],
            arrays["record_offsets"],
            arrays["record_lengths"],
            strict=True,
        ):
            if owner == row:
                records.append(
                    list(map(str, arrays["record_words"][offset : offset + count]))
                )
        assert records == group["records"]


@pytest.mark.parametrize("backend", ["reference", "cpu"])
def test_public_scan_reopens_literal_vectors_across_cpu_chunks_without_live_sources(
    tmp_path, backend
):
    source = tmp_path / "source"
    shutil.copytree(FIXTURES / "local", source)
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath="source"\n',
        encoding="utf-8",
    )
    store = LocalSnapshotStore(tmp_path / "store")
    identifiers = {}
    for version_number, (version, expected) in enumerate(
        ORACLE["captures"].items(), start=1
    ):
        for batch_size in (1, 7):
            identifier = f"{version_number * 10 + batch_size:032x}"
            result = invoke(
                tmp_path,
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
                "--batch-size",
                str(batch_size),
                "--format",
                "json",
            )
            assert result.returncode == expected["exit"], result.stderr
            assert not result.stderr
            snapshot = store.open(identifier)
            assert json.loads(result.stdout)["result"] == snapshot.metadata.to_dict()
            _assert_capture(snapshot, expected)
            identifiers[version] = identifier
    # Remove the configured source path, not just the configuration file.
    source.rename(tmp_path / "offline-source")
    assert not source.exists()
    baseline = identifiers["baseline-v1"]
    common = ["--store", str(store.root)]
    original = {
        path.relative_to(store.snapshots): sha256(path.read_bytes()).hexdigest()
        for path in store.snapshots.rglob("*")
        if path.is_file()
    }
    for version, expected in ORACLE["captures"].items():
        _assert_capture(store.open(identifiers[version]), expected)
        why = invoke(
            tmp_path,
            "why",
            baseline,
            identifiers[version],
            *common,
            "--incident-window-ns",
            "100",
            "--incident-clock",
            "fixture-clock",
            "--format",
            "json",
        )
        expected_exit = {"baseline-v1": 0, "mutation-v1": 1, "missing-v1": 4}[version]
        assert why.returncode == expected_exit, why.stderr
        assert not why.stderr
        explanation = json.loads(why.stdout)["result"]
        assert [check["status"] for check in explanation["checks"]] == expected[
            "checks"
        ]
        assert [check["edge_id"] for check in explanation["checks"]] == ORACLE["graph"][
            "edge_id"
        ]
        if version == "mutation-v1":
            analysis = explanation["incidents"]["analysis"]["items"][0]
            assert analysis["candidate"]["artifact_id"] == [
                ORACLE["mutation"]["candidate_artifact_id"]
            ]
            assert analysis["timing"]["time_valid"] == ["0"]
            assert analysis["clock_domain"] is None
            assert (
                explanation["registry"]["observation_count"]
                == ORACLE["mutation"]["repeat_observation_count"]
            )
        if version != "baseline-v1":
            diff = invoke(
                tmp_path,
                "diff",
                baseline,
                identifiers[version],
                *common,
                "--format",
                "json",
            )
            assert (
                diff.returncode == ORACLE["diff"][version]["exit"] and not diff.stderr
            )
            page = json.loads(diff.stdout)["result"]
            for column in ("artifact_id", "status"):
                assert page["columns"][column] == ORACLE["diff"][version][column]
    mutation = identifiers["mutation-v1"]
    text = invoke(
        tmp_path,
        "why",
        baseline,
        mutation,
        *common,
        "--incident-window-ns",
        "100",
        "--incident-clock",
        "fixture-clock",
        "--format",
        "text",
        "--ascii",
        "--width",
        "200",
    )
    assert text.returncode == 1 and not text.stderr
    human = text.stdout.decode("utf-8")
    assert "Scope candidates 1; earliest UNKNOWN; possibly earliest 1" in human
    assert 'conditions.failed = "3"' in human
    assert 'registry.observation_count = "1"' in human
    assert all(f"checks[{edge}].status = FAIL (1)" in human for edge in (0, 1, 2))
    impact = invoke(
        tmp_path,
        "export",
        "impact",
        baseline,
        mutation,
        *common,
        "--artifact-id",
        "1",
        "--format",
        "json",
    )
    assert impact.returncode == 1 and not impact.stderr
    columns = json.loads(impact.stdout)["result"]["columns"]
    assert columns["artifact_id"] == ORACLE["mutation"]["potential_impact_from_A"]
    assert [
        artifact
        for artifact, flags in zip(
            columns["artifact_id"], columns["flags"], strict=True
        )
        if int(flags) & 2
    ] == ORACLE["mutation"]["observed_changed_from_A"]
    companion = tmp_path / "diff.metadata.json"
    table = invoke(
        tmp_path,
        "diff",
        baseline,
        mutation,
        *common,
        "--format",
        "csv",
        "--metadata",
        str(companion),
    )
    assert table.returncode == 1 and not table.stderr
    assert (
        json.loads(companion.read_bytes())["primary"]["sha256"]
        == sha256(table.stdout).hexdigest()
    )
    rows = list(csv.DictReader(StringIO(table.stdout.decode("utf-8"))))
    assert [row["artifact_id"] for row in rows] == ORACLE["diff"]["mutation-v1"][
        "artifact_id"
    ]
    assert [int(row["status"]) for row in rows] == ORACLE["diff"]["mutation-v1"][
        "status"
    ]
    graph_args = ["lineage", mutation, *common, "--artifact-id", "1", "--all-depths"]
    graph = invoke(tmp_path, *graph_args, "--format", "json")
    dot = invoke(tmp_path, *graph_args, "--format", "dot")
    assert (
        graph.returncode == dot.returncode == 0 and not graph.stderr and not dot.stderr
    )
    document = json.loads(graph.stdout)
    for name, values in ORACLE["graph"].items():
        assert document["result"]["columns"][name] == values
    drawing = dot.stdout.decode("utf-8")
    encoded = re.search(r'pipewhy_metadata_base64="([^"]+)"', drawing)
    assert encoded is not None
    assert json.loads(base64.b64decode(encoded[1], validate=True)) == document
    assert re.findall(r'^  "artifact_(\d+)" \[', drawing, re.MULTILINE) == [
        "1",
        "2",
        "3",
        "4",
    ]
    assert re.findall(r'"artifact_(\d+)" -> "artifact_(\d+)"', drawing) == [
        ("1", "2"),
        ("2", "3"),
        ("2", "4"),
    ]
    detail = invoke(
        tmp_path,
        "diff",
        baseline,
        mutation,
        *common,
        "--resolution",
        "value",
        "--format",
        "json",
    )
    assert detail.returncode == 4 and not detail.stderr
    unavailable = json.loads(detail.stdout)["result"]
    assert unavailable["availability"] == "UNAVAILABLE"
    assert unavailable["reason"] == "COMPARISON_DETAIL_NOT_SUPPLIED"
    assert (
        unavailable["requested_resolution"] == "value"
        and unavailable["returned_count"] == "0"
    )
    assert {
        path.relative_to(store.snapshots): sha256(path.read_bytes()).hexdigest()
        for path in store.snapshots.rglob("*")
        if path.is_file()
    } == original


def test_interrupted_public_scan_has_no_complete_snapshot_or_success_receipt(tmp_path):
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps((FIXTURES / "local").as_posix())
        + "\n",
        encoding="utf-8",
    )
    root = tmp_path / "store"
    identifier = "e" * 32
    helper = Path(__file__).parents[1] / "helpers" / "scan_interrupt.py"
    with subprocess.Popen(
        [sys.executable, str(helper), str(config), str(root), identifier],
        cwd=tmp_path,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as process:
        ready = root / "scan-ready"
        deadline = time.monotonic() + 20
        try:
            while (
                not ready.exists()
                and process.poll() is None
                and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            reached_publication = ready.exists()
        finally:
            if process.poll() is None:
                process.kill()
            output, errors = process.communicate(timeout=10)
    assert reached_publication, errors
    assert process.returncode != 0 and output == b""
    store = LocalSnapshotStore(root)
    assert store.list_snapshots() == ()
    attempts = store.inspect_incomplete()
    assert len(attempts) == 1
    assert attempts[0].snapshot_id == identifier and attempts[0].phase == "VALIDATED"
    with pytest.raises(FileNotFoundError):
        store.open(identifier)


@pytest.mark.parametrize("group_name", ["cents", "mutated_cents", "dollars"])
@pytest.mark.parametrize("partitions", [1, 2, 7])
def test_cpu_partitioned_and_repeated_results_match_literal_oracle(
    group_name, partitions
):
    group = ORACLE["groups"][group_name]
    context = FingerprintContext(
        ORACLE["context"]["schema_id"], ORACLE["context"]["profile_id"]
    )
    records = [array("Q", map(int, record)) for record in group["records"]]
    batch = RecordBatch(
        context.profile_id,
        array("Q", [*records[0], *records[1]]),
        array("Q", [0, len(records[0])]),
        array("Q", map(len, records)),
    )
    for _ in range(2):
        state = fingerprint_batch(
            batch.words, batch.offsets, batch.lengths, context, partitions=partitions
        )
        assert list(map(str, state.words)) == group["fingerprint_words"]
    split = (
        RecordBatch(
            context.profile_id, record, array("Q", [0]), array("Q", [len(record)])
        )
        for record in records
    )
    assert (
        list(map(str, fingerprint_batches(split, context, partitions=partitions).words))
        == group["fingerprint_words"]
    )


def test_dataset_only_capture_cannot_invent_historical_values_after_source_goes_offline(
    tmp_path,
):
    source = tmp_path / "source"
    shutil.copytree(FIXTURES / "local", source)
    config = tmp_path / "pipewhy.toml"
    config.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath="source"\n',
        encoding="utf-8",
    )
    for version, identifier in (("baseline-v1", "a" * 32), ("mutation-v1", "b" * 32)):
        captured = invoke(
            tmp_path,
            "scan",
            "fixture",
            "--config",
            str(config),
            "--source-version",
            version,
            "--snapshot-id",
            identifier,
            "--format",
            "json",
        )
        assert captured.returncode == 0 and not captured.stderr
        assert json.loads(captured.stdout)["result"]["resolution"] == "dataset"
    source.rename(tmp_path / "offline-source")
    result = invoke(
        tmp_path,
        "diff",
        "a" * 32,
        "b" * 32,
        "--store",
        str(tmp_path / "store"),
        "--resolution",
        "value",
        "--format",
        "json",
    )
    assert result.returncode == 4 and not result.stderr
    page = json.loads(result.stdout)["result"]
    assert (
        page["availability"] == "UNAVAILABLE"
        and page["reason"] == "DETAIL_NOT_RETAINED"
    )
    assert page["columns"]["artifact_id"] == [] and page["total_count"] is None
