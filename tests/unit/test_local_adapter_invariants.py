import json
from pathlib import Path
import random
import shutil

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.model.tables import validate_payloads
from pipewhy.normalize.profiles import Profile

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


def arrays(columns):
    return tuple(
        (name, column.typecode, column.tobytes())
        for name, column in sorted(columns.items())
    )


def capture(source, profile):
    discovered = source.discover(batch_size=2)
    return (
        tuple(arrays(columns) for columns in discovered.batches),
        tuple(buffer.tobytes() for buffer in discovered.labels),
        tuple(
            (
                version,
                artifact,
                result.status,
                result.reason,
                result.profile_id,
                result.expected_records,
                result.returned_records,
                tuple(
                    (batch.record_ids.tobytes(), arrays(batch.columns))
                    for batch in result.batches
                ),
            )
            for version in ("baseline-v1", "mutation-v1", "missing-v1")
            for artifact in range(1, 5)
            for result in [
                source.read(artifact, version, profile=profile, batch_size=1)
            ]
        ),
        arrays(source.lineage().edges),
        source.lineage().evidence,
        source.lineage().transforms,
    )


@pytest.mark.parametrize("profile", list(Profile))
def test_repeated_and_relocated_sources_have_identical_results(tmp_path, profile):
    source = LocalFixtureAdapter(FIXTURES)
    original = capture(source, profile)
    assert capture(source, profile) == original
    relocated = tmp_path / "relocated source"
    shutil.copytree(FIXTURES, relocated)
    assert capture(LocalFixtureAdapter(relocated), profile) == original


@pytest.mark.parametrize("profile", list(Profile))
def test_version_selection_is_independent_of_read_order(profile):
    source = LocalFixtureAdapter(FIXTURES)
    versions = ["baseline-v1", "mutation-v1", "missing-v1"] * 4
    random.Random(719).shuffle(versions)
    for version in versions:
        result = source.read(2, version, profile=profile)
        batch = result.batches[0]
        index = batch.columns["value_id"].index(7)
        offset = batch.columns["payload_offset"][index]
        assert batch.columns["payload_words"][offset] == (
            251 if version == "mutation-v1" else 250
        )
        assert result.source_version == version
        missing = source.read(3, version, profile=profile)
        assert missing.status == (
            "UNAVAILABLE" if version == "missing-v1" else "COMPLETE"
        )


@pytest.mark.parametrize(
    "version,returned,failed",
    [("baseline-v1", 8, 0), ("mutation-v1", 8, 0), ("missing-v1", 6, 1)],
)
@pytest.mark.parametrize("batch_size", [1, 3, 1000])
def test_discovery_read_and_failure_counts_reconcile(
    version, returned, failed, batch_size
):
    source = LocalFixtureAdapter(FIXTURES)
    discovery = source.discover(batch_size=batch_size)
    assert discovery.coverage == "COMPLETE"
    artifact_ids, datasets = [], []
    for columns in discovery.batches:
        artifact_ids.extend(columns["artifact_id"])
        datasets.extend(
            artifact
            for artifact, kind in zip(
                columns["artifact_id"], columns["kind_id"], strict=True
            )
            if kind == 1
        )
    assert artifact_ids == [0, 1, 2, 3, 4]
    assert datasets == [1, 2, 3, 4]
    results = [
        source.read(artifact, version, batch_size=batch_size) for artifact in datasets
    ]
    assert sum(result.expected_records or 0 for result in results) == 8
    assert sum(result.returned_records for result in results) == returned
    assert sum(result.status == "UNAVAILABLE" for result in results) == failed
    assert sum(result.status == "COMPLETE" for result in results) == 4 - failed
    missing_records = sum(
        result.expected_records
        for result in results
        if result.status == "UNAVAILABLE" and result.expected_records is not None
    )
    assert returned + missing_records == 8
    assert all(
        result.reason == "INJECTED_READ_FAILURE"
        for result in results
        if result.status == "UNAVAILABLE"
    )


def test_batched_values_cross_bitmap_word_boundary_without_losing_ids(tmp_path):
    directory = tmp_path / "source"
    shutil.copytree(FIXTURES, directory)
    file = directory / "baseline.json"
    document = json.loads(file.read_text(encoding="utf-8"))
    original = document["values"]
    expanded = {
        "value_id": list(range(66)),
        "artifact_id": [1] * 66,
        "record_id": [record for record in range(33) for _ in range(2)],
        "field_id": [field for _ in range(33) for field in (0, 1)],
        "type": ["int"] * 66,
        "value": [
            str(value) for record in range(33) for value in (record, record + 100)
        ],
    }
    for name in expanded:
        expanded[name].extend(
            [value + 62 for value in original[name][4:]]
            if name == "value_id"
            else original[name][4:]
        )
    document["values"] = expanded
    file.write_text(json.dumps(document), encoding="utf-8")
    mutation_file = directory / "mutation.json"
    mutation = json.loads(mutation_file.read_text(encoding="utf-8"))
    mutation["changes"][0]["value_id"] = 69
    mutation_file.write_text(json.dumps(mutation), encoding="utf-8")
    source = LocalFixtureAdapter(directory)
    whole = source.read(1, "baseline-v1", batch_size=33)
    assert whole.expected_records == whole.returned_records == 33
    columns = whole.batches[0].columns
    validate_payloads("values", columns)
    assert columns["validity_bitmap"].tolist() == [2**64 - 1, 3]
    assert columns["value_id"].tolist() == list(range(66))
    single = source.read(1, "baseline-v1", batch_size=1)
    assert [
        identifier
        for batch in single.batches
        for identifier in batch.columns["value_id"]
    ] == list(range(66))
    assert [
        word for batch in single.batches for word in batch.columns["payload_words"]
    ] == columns["payload_words"].tolist()
    assert all(
        batch.columns["validity_bitmap"].tolist() == [3] for batch in single.batches
    )
