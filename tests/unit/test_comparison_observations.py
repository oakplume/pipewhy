from array import array
from dataclasses import replace

import pytest

from pipewhy.compare.observations import ArtifactObservations
from pipewhy.model.tables import NULL_ID


def test_observation_views_retain_readonly_borrows_and_scope_boundaries(
    observation_columns, comparison_context
):
    columns = observation_columns([{"id": 7, "parent": 99}, {"id": 0}])
    source = memoryview(columns["artifact_id"])
    columns["artifact_id"] = source
    view = ArtifactObservations(comparison_context, columns)
    source.release()
    assert view.size == 2
    assert view.columns["artifact_id"].tolist() == [7, 0]
    assert view.context == comparison_context
    assert all(buffer.readonly for buffer in view.columns.values())
    with pytest.raises(AttributeError):
        setattr(view, "context", comparison_context)
    with pytest.raises(TypeError):
        view.columns["artifact_id"][0] = 99


@pytest.mark.parametrize(
    "column,index,value,message",
    [
        ("artifact_id", 1, 1, "Artifact IDs must be unique"),
        ("artifact_id", 0, NULL_ID, "non-sentinel"),
        ("observation_id", 1, 100, "Observation IDs must be unique"),
        ("level", 0, 2, "Unsupported observation"),
        ("observation_status", 0, 3, "Unsupported observation"),
        ("read_complete", 0, 2, "Unsupported observation"),
        ("observation_id", 0, NULL_ID, "Null observation IDs"),
        ("fingerprint_length", 0, 0, "Captured state"),
        ("fingerprint_offset", 0, NULL_ID, "slice exceeds"),
        ("fingerprint_length", 0, NULL_ID, "slice exceeds"),
        ("fingerprint_words", 0, 99, "state version"),
        ("parent_id", 0, 1, "containment has a cycle"),
    ],
)
def test_malformed_observation_rows_fail_before_classification(
    observation_columns, comparison_context, column, index, value, message
):
    columns = observation_columns([{"id": 1}, {"id": 2}])
    columns[column][index] = value
    with pytest.raises(ValueError, match=message):
        ArtifactObservations(comparison_context, columns)


def test_exact_types_counts_and_columns_are_required(
    observation_columns, comparison_context
):
    columns = observation_columns([{"id": 1}])
    columns["level"] = array("Q", [1])
    with pytest.raises(TypeError, match="requires uint8"):
        ArtifactObservations(comparison_context, columns)
    columns = observation_columns([{"id": 1}])
    columns["observed_at_ns"] = array("Q")
    with pytest.raises(ValueError, match="row columns must align"):
        ArtifactObservations(comparison_context, columns)
    columns = observation_columns([])
    columns["unexpected"] = array("Q")
    with pytest.raises(ValueError, match="column set"):
        ArtifactObservations(comparison_context, columns)


@pytest.mark.parametrize(
    "row,message",
    [
        ({"id": 1, "status": 0, "complete": 1}, "Noncaptured observations"),
        (
            {"id": 1, "status": 2, "observation": NULL_ID, "time": 0},
            "Null observation IDs",
        ),
        ({"id": 0, "level": 0, "status": 1}, "Structural containers"),
        (
            {"id": 1, "status": 0, "observation": NULL_ID, "time": 1000},
            "Null observation IDs",
        ),
    ],
)
def test_uncertainty_and_structural_observation_invariants(
    observation_columns, comparison_context, row, message
):
    with pytest.raises(ValueError, match=message):
        ArtifactObservations(comparison_context, observation_columns([row]))


def test_multi_node_cycles_fail_but_shared_ancestors_and_external_parents_work(
    observations,
):
    with pytest.raises(ValueError, match="containment has a cycle"):
        observations([{"id": 1, "parent": 2}, {"id": 2, "parent": 1}])
    assert (
        observations(
            [{"id": 0, "level": 0}, {"id": 1, "parent": 0}, {"id": 2, "parent": 0}]
        ).size
        == 3
    )
    assert observations([{"id": 1, "parent": 99}]).size == 1


def test_unknown_algorithm_words_remain_opaque(observations, comparison_context):
    unknown = replace(comparison_context, algorithm_id="0" * 64)
    view = observations([{"id": 1, "wire": [99, 88, 77]}], context=unknown)
    assert view.columns["fingerprint_words"].tolist() == [99, 88, 77]
