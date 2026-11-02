from array import array
from collections.abc import Buffer

import pytest

from pipewhy.model.tables import SCHEMA_VERSION, TABLE_SCHEMAS, validate_columns


def artifact_columns() -> dict[str, Buffer]:
    return {
        "artifact_id": array("Q", [1, 2]),
        "parent_id": array("Q", [2**64 - 1, 1]),
        "kind_id": array("B", [0, 1]),
        "name_id": array("Q", [10, 20]),
    }


@pytest.mark.parametrize("table", list(TABLE_SCHEMAS))
def test_every_table_accepts_empty_columns(table):
    schema = TABLE_SCHEMAS[table]
    columns = {
        name: array("B" if name in schema.codes else "Q")
        for name in schema.columns + schema.auxiliary
    }
    views = validate_columns(table, columns)
    assert set(views) == set(columns)
    assert all(view.length == 0 for view in views.values())


def test_artifact_schema_borrows_without_copying():
    columns = artifact_columns()
    views = validate_columns("artifacts", columns)
    assert views["artifact_id"].buffer.tolist() == [1, 2]
    assert views["artifact_id"].buffer.obj is columns["artifact_id"]
    assert views["kind_id"].dtype == "uint8"


@pytest.mark.parametrize("column", ["artifact_id", "parent_id", "kind_id", "name_id"])
def test_each_wrong_dtype_is_rejected(column):
    columns = artifact_columns()
    columns[column] = array("i", [1, 2])
    with pytest.raises(TypeError, match=f"artifacts.{column} requires"):
        validate_columns("artifacts", columns)


def test_column_lengths_must_match():
    columns = artifact_columns()
    columns["kind_id"] = array("B", [1])
    with pytest.raises(ValueError, match="different lengths"):
        validate_columns("artifacts", columns)


def test_missing_column_is_explicit():
    columns = artifact_columns()
    del columns["name_id"]
    with pytest.raises(ValueError, match="missing=.*name_id"):
        validate_columns("artifacts", columns)


def test_unknown_column_is_not_ignored():
    columns = artifact_columns()
    columns["future_id"] = array("Q", [1, 2])
    with pytest.raises(ValueError, match="unexpected=.*future_id"):
        validate_columns("artifacts", columns)


def test_version_check_precedes_buffer_inspection():
    with pytest.raises(ValueError, match="Unsupported schema version"):
        validate_columns("artifacts", {}, version="2.0")
    assert SCHEMA_VERSION == "1.0"


def test_unknown_table_is_rejected():
    with pytest.raises(ValueError, match="Unknown table"):
        validate_columns("invented", {})


def test_multidimensional_column_is_rejected():
    columns = artifact_columns()
    columns["kind_id"] = memoryview(bytearray(2)).cast("B", shape=[1, 2])
    with pytest.raises(ValueError, match="one-dimensional"):
        validate_columns("artifacts", columns)
