from array import array
from dataclasses import FrozenInstanceError
import json
from pathlib import Path
import shutil

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import (
    validate_columns,
    validate_payloads,
    validate_relationships,
)
from pipewhy.normalize.profiles import Profile

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.fixture
def source():
    return LocalFixtureAdapter(FIXTURES)


@pytest.fixture
def directory(tmp_path):
    copied = tmp_path / "source"
    shutil.copytree(FIXTURES, copied)
    return copied


def edit(directory, filename, path, value):
    file = directory / f"{filename}.json"
    document = json.loads(file.read_text(encoding="utf-8"))
    target = document
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    file.write_text(json.dumps(document), encoding="utf-8")


def payloads(result):
    return [
        (
            identifier,
            field,
            kind,
            columns["payload_words"][offset : offset + length].tolist(),
        )
        for _, columns in result.batches
        for identifier, field, kind, offset, length in zip(
            columns["value_id"],
            columns["field_id"],
            columns["type_id"],
            columns["payload_offset"],
            columns["payload_length"],
            strict=True,
        )
    ]


def test_capabilities_describe_actual_fixture_support(source):
    capability = source.capabilities()
    assert capability.schema_version == "1.0"
    assert capability.consistency == "captured-immutable-version"
    assert capability.historical_reads
    assert capability.scalar_types == ("int", "decimal")
    assert capability.lineage == "explicit-within-scope"
    assert capability.failure_injection
    with pytest.raises(FrozenInstanceError):
        setattr(capability, "historical_reads", False)


@pytest.mark.parametrize(
    "size,expected",
    [
        (1, [[0], [1], [2], [3], [4]]),
        (2, [[0, 1], [2, 3], [4]]),
        (100, [[0, 1, 2, 3, 4]]),
    ],
)
def test_discovery_returns_stable_c1_batches_and_labels(source, size, expected):
    discovery = source.discover(batch_size=size)
    assert discovery.namespace == "pipewhy.local.fixture.v1"
    assert discovery.scope == 0
    assert discovery.coverage == "COMPLETE"
    assert [batch["artifact_id"].tolist() for batch in discovery.batches] == expected
    for columns in discovery.batches:
        validate_columns("artifacts", columns)
    labels = LabelDictionary.from_arrays(*discovery.labels)
    assert [labels.resolve(i) for i in range(5)] == ["fixture", "A", "B", "C", "D"]
    assert all(buffer.readonly for buffer in discovery.labels)
    assert source.discover(3).batches[0]["artifact_id"].tolist() == [3]


@pytest.mark.parametrize("profile", list(Profile))
def test_pinned_reads_preserve_exact_values_and_ids(source, profile):
    baseline = source.read(2, "baseline-v1", profile=profile)
    mutation = source.read(2, "mutation-v1", profile=profile)
    assert baseline.status == mutation.status == "COMPLETE"
    assert baseline.reason is None
    assert baseline.expected_records == baseline.returned_records == 2
    assert baseline.profile_id == profile.identity
    assert baseline.namespace == "pipewhy.local.fixture.v1"
    assert baseline.source_version == "baseline-v1"
    assert baseline.artifact_id == 2
    assert payloads(baseline) == [
        (4, 0, 4, [0]),
        (5, 1, 4, [100]),
        (6, 0, 4, [1]),
        (7, 1, 4, [250]),
    ]
    assert payloads(mutation) == [
        (4, 0, 4, [0]),
        (5, 1, 4, [100]),
        (6, 0, 4, [1]),
        (7, 1, 4, [251]),
    ]
    assert payloads(source.read(2, "baseline-v1", profile=profile)) == payloads(
        baseline
    )
    for batch in baseline.batches:
        assert batch.record_ids.tolist() == [0, 1]
        validate_relationships(
            "values",
            batch.columns,
            reference_ids={
                "artifact_ids": array("Q", [2]),
                "field_ids": array("Q", [0, 1]),
            },
        )
        validate_payloads("values", batch.columns)


def test_decimal_scale_follows_selected_profile(source):
    strict = source.read(3, "baseline-v1")
    logical = source.read(3, "baseline-v1", profile=Profile.LOGICAL)
    assert payloads(strict)[1] == (9, 1, 8, [0, 0, 1, 2, 3, 1, 100])
    assert payloads(logical)[1] == (9, 1, 8, [0, 0, 0, 0, 1, 1, 1])
    assert strict.profile_id != logical.profile_id


@pytest.mark.parametrize("size", [1, 2, 3, 1000])
@pytest.mark.parametrize("profile", list(Profile))
def test_read_partitions_keep_rows_fields_and_payloads_together(source, size, profile):
    result = source.read(3, "baseline-v1", profile=profile, batch_size=size)
    assert payloads(result) == payloads(source.read(3, "baseline-v1", profile=profile))
    assert [record for batch in result.batches for record in batch.record_ids] == [0, 1]
    for batch in result.batches:
        validate_payloads("values", batch.columns)
        assert len(batch.record_ids) <= size
        assert len(batch.columns["value_id"]) == 2 * len(batch.record_ids)
        assert batch.columns["payload_offset"][0] == 0


@pytest.mark.parametrize(
    "artifact,version,reason,expected",
    [
        (3, "missing-v1", "INJECTED_READ_FAILURE", 2),
        (1, "future", "UNKNOWN_VERSION", None),
        (99, "baseline-v1", "ARTIFACT_NOT_FOUND", None),
        (0, "baseline-v1", "NOT_DATASET", None),
    ],
)
def test_unavailable_read_is_explicit_not_a_successful_empty(
    source, artifact, version, reason, expected
):
    result = source.read(artifact, version)
    assert (
        result.status,
        result.reason,
        result.expected_records,
        result.returned_records,
        result.batches,
    ) == ("UNAVAILABLE", reason, expected, 0, ())
    assert result.source_version == version


def test_missing_version_retains_other_artifacts_and_baseline_history(source):
    assert source.read(3, "baseline-v1").returned_records == 2
    assert source.read(3, "missing-v1").returned_records == 0
    assert source.read(3, "baseline-v1").returned_records == 2
    assert payloads(source.read(1, "missing-v1")) == payloads(
        source.read(1, "baseline-v1")
    )


def test_lineage_includes_explicit_metadata_and_scoped_completeness(source):
    result = source.lineage()
    assert result.namespace == "pipewhy.local.fixture.v1"
    assert result.coverage == "COMPLETE_WITHIN_SCOPE"
    assert list(zip(result.edges["source_id"], result.edges["target_id"])) == [
        (1, 2),
        (2, 3),
        (2, 4),
    ]
    assert [entry["kind"] for entry in json.loads(result.evidence)] == [
        "declared-copy",
        "declared-transform",
        "declared-copy",
    ]
    assert json.loads(result.transforms)[0]["name"] == "cents_to_dollars_v1"
    assert source.lineage(2).edges["edge_id"].tolist() == []
    validate_columns("edges", result.edges)


def test_output_mutation_cannot_modify_retained_source(source):
    discovery = source.discover()
    discovery.batches[0]["artifact_id"][0] = 99
    read = source.read(2, "baseline-v1")
    read.batches[0].record_ids[0] = 99
    read.batches[0].columns["payload_words"][0] = 999
    lineage = source.lineage()
    lineage.edges["source_id"][0] = 99
    assert source.discover().batches[0]["artifact_id"][0] == 0
    assert source.read(2, "baseline-v1").batches[0].record_ids[0] == 0
    assert payloads(source.read(2, "baseline-v1"))[0] == (4, 0, 4, [0])
    assert source.lineage().edges["source_id"][0] == 1


def test_source_is_captured_before_disk_changes(directory):
    source = LocalFixtureAdapter(directory)
    edit(directory, "baseline", ["values", "value", 1], "999")
    assert payloads(source.read(1, "baseline-v1"))[1] == (1, 1, 4, [100])


@pytest.mark.parametrize("invalid", [0, -1, True, 1.5, "2"])
def test_invalid_batch_sizes_raise(source, invalid):
    with pytest.raises(ValueError, match="Batch size"):
        source.discover(batch_size=invalid)
    with pytest.raises(ValueError, match="Batch size"):
        source.read(1, "baseline-v1", batch_size=invalid)


@pytest.mark.parametrize("invalid", [-1, True, 1.5, "2", 2**64 - 1])
def test_invalid_ids_raise(source, invalid):
    with pytest.raises(ValueError, match="IDs must"):
        source.read(invalid, "baseline-v1")
    with pytest.raises(ValueError, match="IDs must"):
        source.discover(invalid)
    with pytest.raises(ValueError, match="IDs must"):
        source.lineage(invalid)


def test_unknown_scope_and_profile_raise(source):
    with pytest.raises(ValueError, match="Unknown fixture discovery scope"):
        source.discover(99)
    with pytest.raises(ValueError, match="Unknown fixture discovery scope"):
        source.lineage(99)
    with pytest.raises(ValueError):
        source.read(1, "baseline-v1", profile="future")


@pytest.mark.parametrize(
    "filename,path,value,error,match",
    [
        ("baseline", ["namespace"], "other", ValueError, "namespace or schema"),
        ("baseline", ["schema_version"], "2.0", ValueError, "namespace or schema"),
        (
            "baseline",
            ["labels"],
            ["fixture", "A", "B", "C", "A"],
            ValueError,
            "labels must be unique",
        ),
        ("baseline", ["artifacts", "kind_id", 1], 0, ValueError, "root and four"),
        ("baseline", ["artifacts", "parent_id", 3], 2, ValueError, "parents must"),
        ("baseline", ["field_ids"], [0, 2], ValueError, "row_id and amount"),
        ("baseline", ["values"], {"value_id": []}, ValueError, "exact and aligned"),
        ("baseline", ["values", "type"], ["int"], ValueError, "exact and aligned"),
        ("baseline", ["values", "field_id", 1], 0, ValueError, "unique ordered"),
        ("baseline", ["values", "value_id", 0], 0.25, ValueError, "exact uint64"),
        ("baseline", ["artifacts", "kind_id", 0], True, ValueError, "exact uint64"),
        ("baseline", ["values", "value", 1], 100, TypeError, "typed strings"),
        (
            "baseline",
            ["values", "type", 1],
            "text",
            TypeError,
            "Unsupported local fixture scalar type",
        ),
        ("baseline", ["values", "type", 1], "decimal", ValueError, "field schema"),
        ("baseline", ["values", "value", 0], "7", ValueError, "Record key must match"),
        ("baseline", ["source_version"], "unversioned", ValueError, "version identity"),
        ("mutation", ["source_version_id"], True, ValueError, "version identity"),
        ("missing", ["base_version"], "absent", ValueError, "retained baseline"),
        ("mutation", ["changes", 0, "before"], "249", ValueError, "before-value"),
        (
            "mutation",
            ["changes", 0, "artifact_id"],
            1,
            ValueError,
            "retain value identity",
        ),
        ("mutation", ["changes", 0, "value_id"], 99, ValueError, "not in list"),
        ("mutation", ["changes", 0, "artifact_id"], 2.0, ValueError, "exact uint64"),
        (
            "transform",
            ["transforms", 0, "key_field_id"],
            False,
            ValueError,
            "exact uint64",
        ),
        (
            "missing",
            ["failures", 0, "artifact_id"],
            99,
            ValueError,
            "injected-failure evidence",
        ),
        (
            "missing",
            ["failures", 0, "reason"],
            "ignore",
            ValueError,
            "injected-failure evidence",
        ),
        (
            "missing",
            ["failures", 0, "expected_records"],
            2.0,
            ValueError,
            "injected-failure evidence",
        ),
        (
            "missing",
            ["failures", 0, "expected_records"],
            99,
            ValueError,
            "injected-failure evidence",
        ),
        (
            "lineage",
            ["evidence", 1, "evidence_id"],
            0,
            ValueError,
            "Metadata identities",
        ),
        (
            "lineage",
            ["evidence", 0, "kind"],
            "guessed",
            ValueError,
            "evidence metadata",
        ),
        (
            "lineage",
            ["evidence", 0, "description"],
            "",
            ValueError,
            "evidence metadata",
        ),
        (
            "lineage",
            ["evidence", 0, "description"],
            None,
            ValueError,
            "evidence metadata",
        ),
        (
            "transform",
            ["transforms", 0, "integer_factor"],
            0,
            ValueError,
            "transform declaration",
        ),
        (
            "transform",
            ["transforms", 0, "integer_factor"],
            100.0,
            ValueError,
            "transform declaration",
        ),
        (
            "transform",
            ["transforms", 0, "invariant"],
            "",
            ValueError,
            "transform declaration",
        ),
        (
            "transform",
            ["transforms", 0, "invariant"],
            None,
            ValueError,
            "transform declaration",
        ),
        ("lineage", ["edges", "target_id", 0], 99, ValueError, "Dangling reference"),
    ],
)
def test_malformed_source_fails_before_serving_results(
    directory, filename, path, value, error, match
):
    edit(directory, filename, path, value)
    with pytest.raises(error, match=match):
        LocalFixtureAdapter(directory)


@pytest.mark.parametrize(
    "filename,key", [("mutation", "changes"), ("missing", "failures")]
)
def test_duplicate_delta_entries_fail(directory, filename, key):
    document = json.loads((directory / f"{filename}.json").read_text(encoding="utf-8"))
    edit(directory, filename, [key], document[key] * 2)
    with pytest.raises(ValueError, match="Duplicate mutation|Invalid injected-failure"):
        LocalFixtureAdapter(directory)


def test_mutation_cannot_change_record_identity(directory):
    edit(
        directory,
        "mutation",
        ["changes"],
        [
            {
                "artifact_id": 2,
                "record_id": 1,
                "field_id": 0,
                "value_id": 6,
                "type": "int",
                "before": "1",
                "after": "99",
            }
        ],
    )
    with pytest.raises(ValueError, match="only amount fields"):
        LocalFixtureAdapter(directory)


@pytest.mark.parametrize(
    "count,record_ids,message",
    [(1, [0], "two fields"), (2, [0, 1], "row_id and amount fields")],
)
def test_partial_or_misassociated_records_fail(directory, count, record_ids, message):
    baseline = json.loads((directory / "baseline.json").read_text(encoding="utf-8"))
    values = {name: column[:count] for name, column in baseline["values"].items()}
    values["record_id"] = record_ids
    edit(directory, "baseline", ["values"], values)
    with pytest.raises(ValueError, match=message):
        LocalFixtureAdapter(directory)


def test_real_empty_dataset_has_complete_zero_count(directory):
    baseline = json.loads((directory / "baseline.json").read_text(encoding="utf-8"))
    edit(directory, "baseline", ["values"], {name: [] for name in baseline["values"]})
    edit(directory, "mutation", ["changes"], [])
    edit(directory, "missing", ["failures"], [])
    result = LocalFixtureAdapter(directory).read(1, "baseline-v1")
    assert (
        result.status,
        result.reason,
        result.expected_records,
        result.returned_records,
        result.batches,
    ) == ("COMPLETE", None, 0, 0, ())


def test_file_and_json_errors_propagate(directory):
    file = directory / "baseline.json"
    file.write_text("{invalid", encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        LocalFixtureAdapter(directory)
    with pytest.raises(FileNotFoundError):
        LocalFixtureAdapter(directory / "absent")
