from array import array
from dataclasses import replace

import pytest

from pipewhy.model.tables import NULL_ID
from pipewhy.query import (
    ArtifactCatalog,
    ArtifactSelector,
    SelectionReason,
    SelectionStatus,
)
from pipewhy.normalize.profiles import Profile


def test_exact_id_and_name_keep_metadata_and_immutable_sorted_ids(catalog):
    view = catalog([(90, NULL_ID, "root"), (20, 90, "child"), (10, 90, "sibling")])
    for selector in (
        ArtifactSelector(artifact_id=20),
        ArtifactSelector(name="child"),
        ArtifactSelector(path=("root", "child")),
    ):
        result = view.resolve(selector)
        assert (
            result.status is SelectionStatus.FOUND
            and result.reason is SelectionReason.MATCH
        )
        assert result.metadata is view.metadata and result.discovery_complete is True
        assert result.selector is selector and result.artifact_id == 20
        assert result.candidate_count == 1 and result.candidate_ids.tolist() == [20]
        assert result.candidate_ids.readonly and type(result.candidate_ids.obj) is bytes
        with pytest.raises(TypeError):
            result.candidate_ids[0] = 10
    assert view.sorted_ids.tolist() == [10, 20, 90] and view.sorted_ids.readonly
    assert view.resolve_name(1) == "child"


def test_ambiguous_prefix_can_resolve_at_a_later_path_component(catalog):
    view = catalog(
        [(90, NULL_ID, "root"), (10, NULL_ID, "root"), (30, 90, "a"), (20, 10, "b")]
    )
    assert (
        view.resolve(ArtifactSelector(path=("root",))).status
        is SelectionStatus.AMBIGUOUS
    )
    assert view.resolve(ArtifactSelector(path=("root", "a"))).artifact_id == 30
    assert view.resolve(ArtifactSelector(path=("root", "b"))).artifact_id == 20


@pytest.mark.parametrize(
    "selector", [ArtifactSelector(name="same"), ArtifactSelector(path=("root", "same"))]
)
def test_duplicate_names_and_full_paths_never_pick_first_row(catalog, selector):
    view = catalog(
        [(90, NULL_ID, "root"), (30, 90, "same"), (20, 90, "same"), (10, 90, "same")]
    )
    result = view.resolve(selector, max_candidates=2)
    assert (
        result.status is SelectionStatus.AMBIGUOUS
        and result.reason is SelectionReason.NOT_UNIQUE
    )
    assert result.candidate_ids.tolist() == [10, 20] and result.candidate_count == 3
    assert result.artifact_id == NULL_ID


@pytest.mark.parametrize(
    "selector",
    [
        ArtifactSelector(artifact_id=99),
        ArtifactSelector(name="absent"),
        ArtifactSelector(path=("absent",)),
        ArtifactSelector(path=("root", "absent")),
        ArtifactSelector(path=("child",)),
    ],
)
def test_absence_is_qualified_by_complete_captured_scope(catalog, selector):
    view = catalog([(1, NULL_ID, "root"), (2, 1, "child")])
    result = view.resolve(selector)
    assert result.status is SelectionStatus.NOT_FOUND_WITHIN_SCOPE
    assert result.reason is SelectionReason.NO_MATCH
    assert result.artifact_id == NULL_ID and result.candidate_count == 0


@pytest.mark.parametrize(
    "selector,count",
    [
        (ArtifactSelector(name="root"), 1),
        (ArtifactSelector(name="missing"), 0),
        (ArtifactSelector(artifact_id=99), 0),
        (ArtifactSelector(path=("root",)), 1),
    ],
)
def test_incomplete_discovery_prevents_name_uniqueness_or_absence_claims(
    catalog, selector, count
):
    view = catalog([(1, NULL_ID, "root")], complete=False)
    result = view.resolve(selector)
    assert result.status is SelectionStatus.UNAVAILABLE
    assert result.reason is SelectionReason.DISCOVERY_INCOMPLETE
    assert result.candidate_count == count and result.artifact_id == NULL_ID
    assert result.discovery_complete is False
    by_id = view.resolve(ArtifactSelector(artifact_id=1))
    assert by_id.status is SelectionStatus.FOUND and by_id.artifact_id == 1


def test_known_ambiguity_remains_proven_in_incomplete_discovery(catalog):
    result = catalog(
        [(2, NULL_ID, "same"), (1, NULL_ID, "same")], complete=False
    ).resolve(ArtifactSelector(name="same"), max_candidates=1)
    assert result.status is SelectionStatus.AMBIGUOUS
    assert result.candidate_ids.tolist() == [1] and result.candidate_count == 2


def test_outside_scope_parent_is_not_invented_as_a_root(catalog):
    view = catalog([(2, 99, "child")])
    assert view.resolve(ArtifactSelector(artifact_id=2)).status is SelectionStatus.FOUND
    assert view.resolve(ArtifactSelector(name="child")).status is SelectionStatus.FOUND
    for path in (("child",), ("missing-ancestor", "child")):
        result = view.resolve(ArtifactSelector(path=path))
        assert result.status is SelectionStatus.UNAVAILABLE
        assert result.reason is SelectionReason.PATH_ANCESTRY_UNAVAILABLE
    assert view.columns["parent_id"].tolist() == [99]


def test_literal_slashes_empty_labels_and_numeric_names_do_not_change_identity(catalog):
    view = catalog([(0, NULL_ID, ""), (2, 0, "a/b"), (3, 0, "0"), (4, 0, "")])
    assert view.resolve(ArtifactSelector(path=("", "a/b"))).artifact_id == 2
    assert view.resolve(ArtifactSelector(path=("", ""))).artifact_id == 4
    assert view.resolve(ArtifactSelector(name="0")).artifact_id == 3
    assert view.resolve(ArtifactSelector(artifact_id=0)).artifact_id == 0
    assert view.resolve(ArtifactSelector(name="")).status is SelectionStatus.AMBIGUOUS
    assert view.resolve(ArtifactSelector(name="a/b")).artifact_id == 2


def test_name_matching_is_exact_unicode_even_with_logical_data_profile(
    catalog, comparison_context
):
    view = catalog(
        [(1, NULL_ID, "Root"), (2, 1, "e\u0301"), (3, 1, "\u00e9"), (4, 1, " root ")],
        changes={
            "context": replace(
                comparison_context.fingerprint, profile_id=Profile.LOGICAL.identity
            )
        },
    )
    assert view.resolve(ArtifactSelector(name="e\u0301")).artifact_id == 2
    assert view.resolve(ArtifactSelector(name="\u00e9")).artifact_id == 3
    assert (
        view.resolve(ArtifactSelector(name="root")).status
        is SelectionStatus.NOT_FOUND_WITHIN_SCOPE
    )
    assert view.resolve(ArtifactSelector(name=" root ")).artifact_id == 4


def test_capture_failures_do_not_hide_a_captured_identity(catalog):
    view = catalog(
        [(1, NULL_ID, "root")],
        changes={
            "coverage": "PARTIAL",
            "expected_records": 1,
            "returned_records": 0,
            "failures": ("READ_FAILED",),
        },
    )
    result = view.resolve(ArtifactSelector(name="root"))
    assert result.status is SelectionStatus.FOUND
    assert result.metadata.coverage == "PARTIAL" and result.metadata.failures == (
        "READ_FAILED",
    )


def test_equal_ids_in_different_namespaces_keep_separate_snapshot_context(catalog):
    first = catalog([(1, NULL_ID, "root")])
    other = catalog(
        [(1, NULL_ID, "root")],
        changes={
            "source_namespace": "other",
            "snapshot_id": "f" * 32,
            "scope": "subset",
        },
    )
    left, right = first.resolve(ArtifactSelector(artifact_id=1)), other.resolve(
        ArtifactSelector(artifact_id=1)
    )
    assert left.artifact_id == right.artifact_id == 1
    assert left.metadata != right.metadata
    assert (
        right.metadata.source_namespace == "other" and right.metadata.scope == "subset"
    )


def test_empty_catalog_and_largest_valid_reference_are_handled(catalog):
    assert (
        catalog([]).resolve(ArtifactSelector(name="")).status
        is SelectionStatus.NOT_FOUND_WITHIN_SCOPE
    )
    view = catalog([(NULL_ID - 1, NULL_ID, "last")])
    assert (
        view.resolve(
            ArtifactSelector(artifact_id=NULL_ID - 1), max_candidates=NULL_ID
        ).artifact_id
        == NULL_ID - 1
    )


def test_deep_path_and_shared_ancestors_need_no_recursion(catalog):
    size = 1100
    view = catalog(
        [
            (index, NULL_ID if index == 0 else index - 1, str(index))
            for index in reversed(range(size))
        ]
    )
    result = view.resolve(ArtifactSelector(path=tuple(map(str, range(size)))))
    assert result.artifact_id == size - 1


def test_catalog_borrows_columns_but_owns_name_dictionary(catalog_inputs):
    metadata, columns, names = catalog_inputs([(1, NULL_ID, "root")])
    view = ArtifactCatalog(metadata, columns, names, discovery_complete=True)
    assert view.columns["artifact_id"].obj is columns["artifact_id"]
    assert all(values.readonly for values in view.columns.values())
    assert not hasattr(view.columns, "__setitem__")
    assert all(
        values.readonly and type(values.obj) is bytes for values in view.name_arrays
    )
    names[1].obj[0] = NULL_ID
    assert view.resolve_name(0) == "root"
    for key, value in (
        ("metadata", metadata),
        ("columns", {}),
        ("discovery_complete", False),
        ("sorted_ids", array("Q")),
    ):
        with pytest.raises(AttributeError):
            setattr(view, key, value)


@pytest.mark.parametrize("rows", [[(1, 1, "self")], [(1, 2, "a"), (2, 1, "b")]])
def test_catalog_containment_cycles_fail(catalog, rows):
    with pytest.raises(ValueError, match="cycle"):
        catalog(rows)


@pytest.mark.parametrize(
    "rows", [[(1, NULL_ID, "a"), (1, NULL_ID, "b")], [(NULL_ID, NULL_ID, "bad")]]
)
def test_duplicate_and_sentinel_ids_fail(catalog, rows):
    with pytest.raises(ValueError, match="unique and non-sentinel"):
        catalog(rows)


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"artifact_id": 1, "name": "a"},
        {"artifact_id": -1},
        {"artifact_id": True},
        {"artifact_id": NULL_ID},
        {"name": 1},
        {"path": "root/a"},
        {"path": []},
        {"path": ()},
        {"path": (1,)},
    ],
)
def test_invalid_selectors_fail(changes):
    with pytest.raises(ValueError):
        ArtifactSelector(**changes)


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, NULL_ID + 1])
def test_invalid_candidate_bounds_fail(catalog, limit):
    with pytest.raises(ValueError, match="positive uint64"):
        catalog([]).resolve(ArtifactSelector(artifact_id=1), max_candidates=limit)


@pytest.mark.parametrize("invalid", [None, object(), "root"])
def test_resolution_requires_typed_selector(catalog, invalid):
    with pytest.raises(TypeError, match="ArtifactSelector"):
        catalog([]).resolve(invalid)


@pytest.mark.parametrize(
    "slot,invalid,message",
    [
        ("metadata", None, "SnapshotMetadata"),
        ("discovery_complete", 1, "completeness must be boolean"),
        ("labels", (), "three captured"),
    ],
)
def test_catalog_control_metadata_is_checked(catalog_inputs, slot, invalid, message):
    metadata, columns, names = catalog_inputs([(1, NULL_ID, "root")])
    options = {
        "metadata": metadata,
        "columns": columns,
        "labels": names,
        "discovery_complete": True,
    }
    options[slot] = invalid
    with pytest.raises((ValueError, TypeError), match=message):
        ArtifactCatalog(**options)


def test_catalog_dictionary_and_column_shapes_are_checked(catalog_inputs):
    metadata, columns, names = catalog_inputs([(1, NULL_ID, "root")])
    columns["name_id"][0] = 1
    with pytest.raises(ValueError, match="name reference"):
        ArtifactCatalog(metadata, columns, names, discovery_complete=True)
    columns.pop("name_id")
    with pytest.raises(ValueError, match="Invalid artifacts columns"):
        ArtifactCatalog(metadata, columns, names, discovery_complete=True)
