from array import array
from decimal import Decimal
import json
from pathlib import Path

from pipewhy.model.tables import validate_columns, validate_relationships

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


def fixture(name):
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def test_baseline_has_independent_expected_records_and_valid_hierarchy():
    baseline = fixture("baseline")
    columns = {
        name: array("B" if name == "kind_id" else "Q", map(int, values))
        for name, values in baseline["artifacts"].items()
    }
    validate_columns("artifacts", columns)
    validate_relationships(
        "artifacts", columns, reference_ids={"name_ids": array("Q", range(5))}
    )
    assert baseline["labels"] == ["fixture", "A", "B", "C", "D"]
    values = baseline["values"]
    assert values["value_id"] == list(range(16))
    records = {}
    for artifact, record, field, kind, raw in zip(
        values["artifact_id"],
        values["record_id"],
        values["field_id"],
        values["type"],
        values["value"],
        strict=True,
    ):
        records.setdefault((artifact, record), {})[field] = (
            Decimal(raw) if kind == "decimal" else int(raw)
        )
    assert records == {
        (1, 0): {0: 0, 1: 100},
        (1, 1): {0: 1, 1: 250},
        (2, 0): {0: 0, 1: 100},
        (2, 1): {0: 1, 1: 250},
        (3, 0): {0: 0, 1: Decimal("1.00")},
        (3, 1): {0: 1, 1: Decimal("2.50")},
        (4, 0): {0: 0, 1: 100},
        (4, 1): {0: 1, 1: 250},
    }
    assert [
        raw for kind, raw in zip(values["type"], values["value"]) if kind == "decimal"
    ] == ["1.00", "2.50"]


def test_mutation_identifies_exactly_one_existing_value():
    baseline = fixture("baseline")
    mutation = fixture("mutation")
    assert mutation["base_version"] == baseline["source_version"]
    assert mutation["changes"] == [
        {
            "artifact_id": 2,
            "record_id": 1,
            "field_id": 1,
            "value_id": 7,
            "type": "int",
            "before": "250",
            "after": "251",
        }
    ]
    before = baseline["values"]["value"]
    after = before.copy()
    for change in mutation["changes"]:
        index = baseline["values"]["value_id"].index(change["value_id"])
        assert before[index] == change["before"]
        after[index] = change["after"]
    assert [
        (i, left, right)
        for i, (left, right) in enumerate(zip(before, after))
        if left != right
    ] == [(7, "250", "251")]


def test_transform_declares_and_satisfies_exact_unit_invariant():
    transform = fixture("transform")["transforms"][0]
    values = fixture("baseline")["values"]
    assert transform["transform_id"] == 0
    assert transform["name"] == "cents_to_dollars_v1"
    assert transform["integer_factor"] == 100
    source = [
        int(raw)
        for artifact, field, raw in zip(
            values["artifact_id"], values["field_id"], values["value"], strict=True
        )
        if artifact == 2 and field == transform["amount_field_id"]
    ]
    converted = [
        Decimal(raw) * transform["integer_factor"]
        for artifact, field, raw in zip(
            values["artifact_id"], values["field_id"], values["value"], strict=True
        )
        if artifact == 3 and field == transform["amount_field_id"]
    ]
    assert converted == source == [100, 250]
    changed = source.copy()
    changed[fixture("mutation")["changes"][0]["record_id"]] = int(
        fixture("mutation")["changes"][0]["after"]
    )
    assert converted != changed


def test_lineage_is_explicit_branch_with_transform_evidence():
    lineage = fixture("lineage")
    columns = {
        name: array("B" if name == "relation_id" else "Q", map(int, values))
        for name, values in lineage["edges"].items()
    }
    validate_columns("edges", columns)
    validate_relationships(
        "edges",
        columns,
        reference_ids={
            "artifact_ids": array("Q", range(5)),
            "evidence_ids": array("Q", range(3)),
            "transform_ids": array("Q", [0]),
        },
    )
    assert list(zip(columns["source_id"], columns["target_id"])) == [
        (1, 2),
        (2, 3),
        (2, 4),
    ]
    assert [entry["kind"] for entry in lineage["evidence"]] == [
        "declared-copy",
        "declared-transform",
        "declared-copy",
    ]


def test_missing_version_declares_unreadability_without_deleting_baseline():
    missing = fixture("missing")
    baseline = fixture("baseline")
    assert missing["base_version"] == baseline["source_version"]
    assert missing["failures"] == [
        {"artifact_id": 3, "reason": "INJECTED_READ_FAILURE", "expected_records": 2}
    ]
    assert baseline["values"]["artifact_id"].count(3) == 4
