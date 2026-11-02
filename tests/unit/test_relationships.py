from array import array
from collections.abc import Buffer

import pytest

from pipewhy.model.tables import NULL_ID, TABLE_SCHEMAS, validate_relationships


def table_columns(table: str) -> dict[str, Buffer]:
    rows = {
        "artifacts": ([1, 2], [NULL_ID, 1], [0, 1], [10, 20]),
        "values": ([1, 2], [1, 2], [5, 5], [0, 1], [0, 1], [1, 1]),
        "observations": (
            [10, 11],
            [1, 2],
            [100, 100],
            [0, 1000],
            [1, 1],
            [7, 7],
            [8, 8],
            [0, 1],
            [1, 1],
        ),
        "edges": ([1, 2], [1, 2], [2, 1], [0, 1], [9, 9], [NULL_ID, 6]),
        "incidents": ([1, 2], [1, 2], [10, 11], [0, 1], [9, 9], [12, 12]),
    }
    schema = TABLE_SCHEMAS[table]
    columns: dict[str, Buffer] = {
        name: array("B" if name in schema.codes else "Q", values)
        for name, values in zip(schema.columns, rows[table], strict=True)
    }
    for name in schema.auxiliary:
        columns[name] = array("Q", [3] if name == "validity_bitmap" else [20, 30])
    return columns


def references() -> dict[str, Buffer]:
    return {
        name: array("Q", values)
        for name, values in {
            "artifact_ids": [1, 2],
            "name_ids": [10, 20],
            "field_ids": [5],
            "snapshot_ids": [100],
            "policy_ids": [7],
            "algorithm_ids": [8],
            "evidence_ids": [9],
            "transform_ids": [6],
            "observation_ids": [11, 10],
            "observation_artifact_ids": [2, 1],
            "grouping_policy_ids": [12],
        }.items()
    }


@pytest.mark.parametrize("table", list(TABLE_SCHEMAS))
def test_valid_foreign_keys_and_identity(table):
    validate_relationships(table, table_columns(table), reference_ids=references())


@pytest.mark.parametrize("table", list(TABLE_SCHEMAS))
def test_empty_table_needs_no_external_context(table):
    schema = TABLE_SCHEMAS[table]
    columns = {
        name: array("B" if name in schema.codes else "Q")
        for name in schema.columns + schema.auxiliary
    }
    validate_relationships(table, columns, reference_ids={})


@pytest.mark.parametrize("table", list(TABLE_SCHEMAS))
@pytest.mark.parametrize(
    "ids,error", [([1, 1], "duplicate"), ([0, NULL_ID], "sentinel")]
)
def test_invalid_primary_identity(table, ids, error):
    columns = table_columns(table)
    columns[TABLE_SCHEMAS[table].columns[0]] = array("Q", ids)
    with pytest.raises(ValueError, match=error):
        validate_relationships(table, columns, reference_ids=references())


def test_dangling_artifact_is_rejected():
    columns = table_columns("values")
    columns["artifact_id"] = array("Q", [1, 99])
    with pytest.raises(ValueError, match="Dangling reference: 99"):
        validate_relationships("values", columns, reference_ids=references())


def test_reference_context_is_required():
    with pytest.raises(ValueError, match="Missing reference context: name_ids"):
        validate_relationships(
            "artifacts", table_columns("artifacts"), reference_ids={}
        )


@pytest.mark.parametrize(
    "values,error",
    [(array("B", [10, 20]), TypeError), (array("Q", [10, 10]), ValueError)],
)
def test_reference_contexts_are_validated(values, error):
    context = references()
    context["name_ids"] = values
    with pytest.raises(error):
        validate_relationships(
            "artifacts", table_columns("artifacts"), reference_ids=context
        )


@pytest.mark.parametrize(
    "parents,reason",
    [([1, 1], "cycle"), ([2, 1], "cycle"), ([NULL_ID, 99], "Dangling")],
)
def test_invalid_artifact_parents(parents, reason):
    columns = table_columns("artifacts")
    columns["parent_id"] = array("Q", parents)
    with pytest.raises(ValueError, match=reason):
        validate_relationships("artifacts", columns, reference_ids=references())


def test_artifact_parents_use_ids_not_physical_row_positions():
    columns = table_columns("artifacts")
    columns["artifact_id"] = array("Q", [2, 1])
    columns["parent_id"] = array("Q", [1, NULL_ID])
    validate_relationships("artifacts", columns, reference_ids=references())


@pytest.mark.parametrize(
    "relations,transforms,error",
    [
        ([3, 0], [NULL_ID, NULL_ID], "Unknown lineage"),
        ([0, 0], [6, NULL_ID], "incompatible"),
        ([1, 0], [NULL_ID, NULL_ID], "incompatible"),
    ],
)
def test_invalid_lineage_semantics(relations, transforms, error):
    columns = table_columns("edges")
    columns["relation_id"] = array("B", relations)
    columns["transform_id"] = array("Q", transforms)
    with pytest.raises(ValueError, match=error):
        validate_relationships("edges", columns, reference_ids=references())


def test_derived_edges_can_have_no_transform_context():
    columns = table_columns("edges")
    columns["relation_id"] = array("B", [2, 2])
    columns["transform_id"] = array("Q", [NULL_ID, NULL_ID])
    context = references()
    del context["transform_ids"]
    validate_relationships("edges", columns, reference_ids=context)


@pytest.mark.parametrize(
    "context_key,replacement,error",
    [
        ("observation_artifact_ids", None, "Missing reference"),
        ("observation_artifact_ids", array("Q", [2]), "lengths differ"),
        ("observation_artifact_ids", array("Q", [1, 2]), "differs"),
    ],
)
def test_incident_observation_artifact_consistency(context_key, replacement, error):
    context = references()
    if replacement is None:
        del context[context_key]
    else:
        context[context_key] = replacement
    with pytest.raises(ValueError, match=error):
        validate_relationships(
            "incidents", table_columns("incidents"), reference_ids=context
        )
