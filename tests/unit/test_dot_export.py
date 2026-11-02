import base64
import json
import re

import pytest

from pipewhy.export import dot_result, json_result
from pipewhy.export.labels import display_label
from pipewhy.lineage import LineageIndex
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, lineage_query


def _edges(text):
    return re.findall(r'^  "artifact_(\d+)" -> "artifact_(\d+)" \[', text, re.MULTILINE)


def _nodes(text):
    return re.findall(r'^  "artifact_(\d+)" \[', text, re.MULTILINE)


def _metadata(text):
    payload = re.search(r'pipewhy_metadata_base64="([A-Za-z0-9+/=]+)"', text)
    assert payload is not None
    return json.loads(base64.b64decode(payload[1], validate=True))


def test_dot_receives_only_selected_nodes_edges_and_complete_metadata(consumer_queries):
    page = consumer_queries.pages.lineage
    text = dot_result(page)
    assert text.startswith("digraph pipewhy {\n") and text.endswith("}\n")
    assert _nodes(text) == ["1", "2", "3"]
    assert _edges(text) == [("2", "3")]
    assert 'pipewhy_edge_id="4"' in text and 'id="edge_4"' in text
    assert 'pipewhy_edge_id="9"' not in text
    assert 'pipewhy_selected_root="true"' in text
    assert "graph=PARTIAL" in text and "edges=1/2" in text and "more=True" in text
    assert _metadata(text) == json.loads(json_result(page))
    assert _metadata(text)["result"]["graph"]["failures"] == ["MISSING_BRANCH"]
    assert 'pipewhy_metadata_encoding="base64-utf8-json"' in text


def test_parallel_edges_cycles_and_self_edges_are_not_collapsed(lineage_graph):
    index = LineageIndex(
        lineage_graph(
            [1, 2],
            [
                (0, 1, 2, 0, 0, NULL_ID),
                (1, 1, 2, 2, 0, NULL_ID),
                (2, 2, 1, 0, 0, NULL_ID),
                (3, 1, 1, 0, 0, NULL_ID),
            ],
        )
    )
    text = dot_result(lineage_query(index, ArtifactSelector(artifact_id=1), depth=None))
    assert not text.startswith("strict")
    assert _nodes(text) == ["1", "2"]
    assert _edges(text) == [("1", "2"), ("1", "2"), ("2", "1"), ("1", "1")]
    assert all(f'id="edge_{i}"' in text for i in range(4))
    assert 'label="DERIVED edge 1"' in text


def test_missing_names_are_distinct_from_known_empty_names(lineage_graph, catalog):
    index = LineageIndex(lineage_graph([1, 2], [(0, 1, 2, 0, 0, NULL_ID)]))
    page = lineage_query(
        index, ArtifactSelector(artifact_id=1), catalog=catalog([(1, NULL_ID, "")])
    )
    text = dot_result(page)
    assert 'pipewhy_name_available="true"' in text
    assert 'pipewhy_name_available="false"' in text
    assert "[name unavailable; artifact 2]" in text
    assert 'label="\\"\\""' in text
    assert _metadata(text)["result"]["missing_name_count"] == "1"


def test_labels_cannot_inject_statements_or_graphviz_macros(lineage_graph, catalog):
    injected = 'é" };\n"artifact_900" -> "artifact_901";\\N\\G'
    index = LineageIndex(lineage_graph([1], []))
    page = lineage_query(
        index,
        ArtifactSelector(artifact_id=1),
        catalog=catalog([(1, NULL_ID, injected)]),
    )
    text = dot_result(page)
    assert _nodes(text) == ["1"] and _edges(text) == []
    assert len(text.splitlines()) == 4
    assert _metadata(text)["result"]["names"]["payload_utf8"] == injected
    assert "é" in text and "\\\\N" in text


def test_unknown_selection_and_known_isolated_root_keep_different_availability(
    lineage_graph,
):
    index = LineageIndex(lineage_graph([1], []))
    unknown = dot_result(lineage_query(index, ArtifactSelector(artifact_id=9)))
    isolated = dot_result(lineage_query(index, ArtifactSelector(artifact_id=1)))
    assert _nodes(unknown) == [] and _edges(unknown) == []
    assert _metadata(unknown)["result"]["availability"] == "UNAVAILABLE"
    assert _metadata(unknown)["result"]["total_count"] is None
    assert _nodes(isolated) == ["1"] and _edges(isolated) == []
    assert _metadata(isolated)["result"]["availability"] == "AVAILABLE"
    assert _metadata(isolated)["result"]["total_count"] == "0"


def test_last_page_does_not_add_preceding_connecting_edges(consumer_queries):
    page = consumer_queries.resume[2](consumer_queries.pages.lineage.next_cursor)
    from pipewhy.query import LineagePage

    assert type(page) is LineagePage
    text = dot_result(page)
    assert _edges(text) == [("1", "2")]
    assert "start=1" in text and "more=False" in text and "edges=1/2" in text
    assert _metadata(text)["result"]["next_cursor"] is None


def test_large_ids_have_stable_quoted_node_names(lineage_graph):
    identifier = (1 << 63) + 1
    index = LineageIndex(lineage_graph([identifier], []))
    text = dot_result(lineage_query(index, ArtifactSelector(artifact_id=identifier)))
    assert _nodes(text) == ["9223372036854775809"]
    assert 'pipewhy_artifact_id="9223372036854775809"' in text


@pytest.mark.parametrize("invalid", [None, object(), {}, []])
def test_non_lineage_sources_are_not_dot_inputs(invalid):
    with pytest.raises(TypeError, match="LineagePage"):
        dot_result(invalid)


@pytest.mark.parametrize(
    "value,ascii_only,expected",
    [
        ("", False, '""'),
        ('quote"\\\n', False, 'quote\\"\\\\\\n'),
        ("é", False, "é"),
        ("é", True, "\\u00e9"),
        ("\x1b[31m", False, "\\u001b[31m"),
    ],
)
def test_display_label_preserves_literal_identity_without_controls(
    value, ascii_only, expected
):
    assert display_label(value, ascii_only=ascii_only) == expected


@pytest.mark.parametrize("invalid", [None, 12, object()])
def test_display_label_never_coerces_non_text_into_a_name(invalid):
    with pytest.raises(TypeError, match="captured strings"):
        display_label(invalid)
