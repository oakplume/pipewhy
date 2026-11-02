from array import array
import json
from pathlib import Path

import pytest

from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import (
    validate_columns,
    validate_payloads,
    validate_relationships,
)

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "model_v1.json").read_text(
        encoding="utf-8"
    )
)


def buffers(definitions, empty=False):
    return {
        name: array(
            "Q" if definition["dtype"] == "uint64" else "B",
            [] if empty else [int(value) for value in definition["values"]],
        )
        for name, definition in definitions.items()
    }


@pytest.mark.parametrize("empty", [True, False])
@pytest.mark.parametrize(
    "table", ["artifacts", "values", "observations", "edges", "incidents"]
)
def test_shared_fixture_passes_all_schema_boundaries(table, empty):
    columns = buffers(FIXTURE["tables"][table], empty)
    references = buffers(FIXTURE["references"])
    views = validate_columns(table, columns, version=FIXTURE["schema_version"])
    assert set(views) == set(FIXTURE["tables"][table])
    validate_relationships(table, columns, reference_ids=references)
    validate_payloads(table, columns)


def test_boundary_fixture_distinguishes_reference_sentinel_from_payload():
    artifacts = buffers(FIXTURE["tables"]["artifacts"])
    payloads = buffers(FIXTURE["tables"]["values"])
    assert artifacts["artifact_id"].tolist() == [0, 18446744073709551614]
    assert artifacts["parent_id"][0] == 18446744073709551615
    assert payloads["payload_words"].tobytes() == b"\x00" * 8 + b"\xff" * 8


def test_fixture_name_ids_resolve_after_label_export_reload():
    labels = LabelDictionary()
    for identifier, name in enumerate(FIXTURE["labels"]):
        assert labels.intern(name) == identifier
    restored = LabelDictionary.from_arrays(*labels.export_arrays())
    names = buffers(FIXTURE["tables"]["artifacts"])["name_id"]
    assert [restored.resolve(identifier) for identifier in names] == ["root", "child"]


def test_shared_bitmap_fixture_crosses_a_word_boundary():
    case = FIXTURE["bitmap_case"]
    words = [int(value) for value in case["words"]]
    present = [
        index
        for index in range(case["row_count"])
        if words[index // 64] & (1 << (index % 64))
    ]
    assert present == case["present_indices"]
