from array import array
import re

import pytest

from pipewhy.export import hierarchy_text
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactSelector, snapshot_query


def _tree(text):
    return text.split("Selected containment tree", 1)[1].split("Captured metadata", 1)[
        0
    ]


def _nodes(text):
    return re.findall(r"(?:├─ |└─ |\+- |`- )(\d+) ", _tree(text))


def test_selected_forest_uses_containment_ids_and_sorted_sibling_order(catalog):
    page = snapshot_query(
        catalog([(3, 1, "C"), (1, NULL_ID, "A"), (4, NULL_ID, "D"), (2, 1, "B")])
    )
    text = hierarchy_text(page)
    tree = _tree(text)
    assert _nodes(text) == ["1", "2", "3", "4"]
    assert (
        "├─ 1 A [root; parent=18446744073709551615; kind=0; name_id=1; depth=0]" in tree
    )
    assert "  ├─ 2 B [child; parent=1;" in tree
    assert "  └─ 3 C [child; parent=1;" in tree
    assert "└─ 4 D [root;" in tree
    assert page.query_id in "".join(text.splitlines())
    assert 'metadata.source_namespace = "fixture"' in text


def test_parent_outside_page_is_not_expanded_or_invented_as_root(catalog):
    source = catalog([(1, NULL_ID, "A"), (2, 1, "B"), (3, 2, "C")])
    first = snapshot_query(source, limit=1)
    second = snapshot_query(source, limit=1, cursor=first.next_cursor)
    text = hierarchy_text(second)
    assert _nodes(text) == ["2"]
    assert "parent outside selected page; parent=1" in "".join(_tree(text).splitlines())
    assert "[root;" not in _tree(text)
    assert "1 A" not in _tree(text) and "3 C" not in _tree(text)
    assert "Returned 1; matching total 3; start 1; more True" in text


def test_ascii_controls_and_empty_labels_are_explicit(catalog):
    page = snapshot_query(catalog([(1, NULL_ID, ""), (2, 1, "é\n\x1b[0m")]))
    text = hierarchy_text(page, ascii_only=True)
    assert text.isascii() and "`- " in text
    assert '1 "" [root;' in _tree(text)
    assert "\\u00e9\\n\\u001b[0m" in _tree(text)
    assert "\x1b" not in text


def test_deep_tree_is_iterative_and_indentation_is_explicitly_bounded(catalog):
    page = snapshot_query(
        catalog([(i, NULL_ID if i == 0 else i - 1, "n") for i in range(1501)]),
        limit=2000,
    )
    text = hierarchy_text(page)
    assert len(_nodes(text)) == 1501
    tree = "".join(_tree(text).splitlines())
    assert "Indentation stops at depth 8" in tree
    assert "1500 n [child; parent=1499; kind=0; name_id=0; depth=1500]" in tree
    assert len(text.encode("utf-8")) < 400000


def test_empty_and_unavailable_selection_keep_source_qualifiers(catalog):
    empty = hierarchy_text(snapshot_query(catalog([])))
    assert _nodes(empty) == []
    assert "AVAILABLE | NO_MATCH" in empty
    unknown = snapshot_query(
        catalog([(1, NULL_ID, "A")], complete=False), ArtifactSelector(name="A")
    )
    text = hierarchy_text(unknown)
    assert _nodes(text) == [] and "UNAVAILABLE" in text
    assert "discovery_complete = false" in text


def test_hierarchy_preserves_full_coverage_even_for_a_selected_root(catalog):
    source = catalog(
        [(1, NULL_ID, "A")],
        changes={"coverage": "PARTIAL", "failures": ("UNRELATED_READ_FAILURE",)},
    )
    text = hierarchy_text(snapshot_query(source))
    assert 'metadata.coverage.status = "PARTIAL"' in text
    assert 'metadata.coverage.failures = ["UNRELATED_READ_FAILURE"]' in text


def test_output_budget_fails_instead_of_returning_half_a_tree(catalog):
    page = snapshot_query(catalog([(1, NULL_ID, "A"), (2, 1, "B")]))
    expected = hierarchy_text(page, width=40)
    assert (
        hierarchy_text(page, width=40, max_bytes=len(expected.encode("utf-8")))
        == expected
    )
    with pytest.raises(ValueError, match="max_bytes"):
        hierarchy_text(page, width=40, max_bytes=len(expected.encode("utf-8")) - 1)


@pytest.mark.parametrize("parents", [(1, 2), (2, 1)])
def test_unrooted_cycles_fail_without_looping(catalog, parents):
    page = snapshot_query(catalog([(1, NULL_ID, "A"), (2, NULL_ID, "B")]))
    columns = {
        **page.columns,
        "parent_id": memoryview(array("Q", parents).tobytes()).cast("Q"),
    }
    with pytest.raises(ValueError, match="unrooted cycle"):
        hierarchy_text(page._replace(columns=columns))


def test_duplicate_ids_and_unequal_columns_reject(catalog):
    page = snapshot_query(catalog([(1, NULL_ID, "A"), (2, 1, "B")]))
    duplicated = {
        **page.columns,
        "artifact_id": memoryview(array("Q", [1, 1]).tobytes()).cast("Q"),
    }
    with pytest.raises(ValueError, match="unique"):
        hierarchy_text(page._replace(columns=duplicated))
    shortened = {**page.columns, "parent_id": page.columns["parent_id"][:1]}
    with pytest.raises(ValueError, match="equal lengths"):
        hierarchy_text(page._replace(columns=shortened))


@pytest.mark.parametrize("invalid", [None, object(), {}, []])
def test_original_sources_are_not_tree_inputs(invalid):
    with pytest.raises(TypeError, match="SnapshotPage"):
        hierarchy_text(invalid)
