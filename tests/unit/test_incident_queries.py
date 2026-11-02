from dataclasses import replace
import json

import pytest

from pipewhy.compare import Availability
from pipewhy.lineage import IncidentFlags, IncidentPolicy, IncidentRegistry
from pipewhy.model.tables import NULL_ID
from pipewhy.query import IncidentFilter, IncidentView, QueryReason, incident_query

POLICY = IncidentPolicy(10, "capture-clock")


@pytest.fixture
def query_registry(incident_source):
    registry = IncidentRegistry("d" * 32, POLICY)
    for sequence, start in enumerate((0, 5, 10, 11), 1):
        registry = registry.register(incident_source(sequence, start)).registry
    return registry.register(incident_source(5, known=False)).registry


def test_episode_page_keeps_policy_full_keys_counts_and_explicit_missing_explanation(
    query_registry,
):
    page = incident_query(query_registry, limit=1, event_limit=1)
    assert page.schema_version == "1.0" and page.family == "incident"
    assert page.registry_id == "d" * 32 and page.policy is query_registry.policy
    assert (
        page.view is IncidentView.EPISODES
        and page.availability is Availability.AVAILABLE
    )
    assert page.reason is QueryReason.NONE
    assert page.scope_episode_count == page.total_count == 3
    assert page.scope_observation_count == 5 and page.returned_count == 1
    assert page.columns["incident_id"].tolist() == [0]
    assert page.columns["anchor_at_ns"].tolist() == [0]
    assert page.columns["anchor_valid"].tolist() == [1]
    assert page.columns["occurrence_count"].tolist() == [2]
    assert (
        page.event_total_count == 2 and page.events_truncated and page.event_limit == 1
    )
    assert page.events["observation_index"].tolist() == [0]
    assert page.events["flags"].tolist() == [IncidentFlags.NEW_EPISODE]
    group = json.loads(page.keys.resolve(page.columns["group_key_id"][0]))
    assert group[:7] == [
        "anchored-window-v1",
        "10",
        "capture-clock",
        "fixture",
        "all",
        "0",
        "DIRECT_CONTENT_CHANGE",
    ]
    observation = json.loads(page.keys.resolve(page.events["observation_key_id"][0]))
    assert observation[2:6] == ["a" * 32, f"{1:032x}", "100", "100"]
    assert page.analysis_availability is Availability.UNAVAILABLE
    assert page.analysis_reason is QueryReason.REFERENCE_EVIDENCE_NOT_SUPPLIED
    assert page.truncated and page.start == 0 and page.limit == 1
    assert page.max_key_bytes == 1048576
    assert not hasattr(page.columns, "__setitem__")
    assert all(
        view.readonly and type(view.obj) is bytes
        for view in (*page.columns.values(), *page.events.values(), *page.keys)
    )


def test_primary_episode_cursor_never_reassigns_ids(query_registry):
    first = incident_query(query_registry, limit=1)
    middle = incident_query(query_registry, limit=1, cursor=first.next_cursor)
    last = incident_query(query_registry, limit=1, cursor=middle.next_cursor)
    assert middle.columns["incident_id"].tolist() == [1]
    assert last.columns["incident_id"].tolist() == [2]
    assert last.columns["anchor_valid"].tolist() == [0]
    assert last.events["flags"][0] & IncidentFlags.TIME_UNKNOWN
    assert last.start == 2 and not last.truncated and last.next_cursor is None


def test_observation_view_can_page_beyond_episode_related_prefix(query_registry):
    selector = IncidentFilter(incident_id=0)
    first = incident_query(query_registry, selector, view="observations", limit=1)
    second = incident_query(
        query_registry,
        selector,
        view=IncidentView.OBSERVATIONS,
        limit=1,
        cursor=first.next_cursor,
    )
    assert first.total_count == 2 and first.returned_count == 1
    assert first.columns["observation_index"].tolist() == [0]
    assert second.columns["observation_index"].tolist() == [1]
    assert (
        first.columns["incident_id"].tolist()
        == second.columns["incident_id"].tolist()
        == [0]
    )
    assert second.columns["flags"].tolist() == [IncidentFlags.RECURRENCE]
    assert all(len(view) == 0 for view in first.events.values())
    assert first.event_total_count == 0 and not first.events_truncated
    assert not second.truncated and second.next_cursor is None
    assert (
        json.loads(second.keys.resolve(second.columns["observation_key_id"][0]))[3]
        == f"{2:032x}"
    )


def test_namespace_scope_and_artifact_filters_do_not_mix_equal_numeric_ids(
    query_registry, incident_source, after_context
):
    registry = query_registry.register(
        incident_source(6, 12, context=replace(after_context, source_namespace="other"))
    ).registry
    registry = registry.register(
        incident_source(7, 13, context=replace(after_context, scope="subset"))
    ).registry
    all_rows = incident_query(registry)
    assert all_rows.total_count == 5
    namespace = incident_query(registry, IncidentFilter(source_namespace="fixture"))
    assert namespace.columns["incident_id"].tolist() == [0, 1, 2, 4]
    qualified = incident_query(
        registry, IncidentFilter(source_namespace="fixture", scope="all", artifact_id=0)
    )
    assert qualified.columns["incident_id"].tolist() == [0, 1, 2]
    foreign = incident_query(
        registry,
        IncidentFilter(source_namespace="other", scope="all", artifact_id=0),
        view="observations",
    )
    assert foreign.columns["incident_id"].tolist() == [3]
    wrong_artifact = incident_query(
        registry, IncidentFilter(source_namespace="fixture", scope="all", artifact_id=1)
    )
    assert wrong_artifact.total_count == wrong_artifact.returned_count == 0
    wrong_scope = incident_query(
        registry, IncidentFilter(source_namespace="fixture", scope="missing")
    )
    assert wrong_scope.reason is QueryReason.NO_MATCH


def test_full_utf8_keys_are_bounded_without_truncated_identities(query_registry):
    full = incident_query(query_registry, IncidentFilter(incident_id=0))
    exact = incident_query(
        query_registry,
        IncidentFilter(incident_id=0),
        max_key_bytes=len(full.keys.payload),
    )
    assert exact.availability is Availability.AVAILABLE and exact.keys == full.keys
    failed = incident_query(
        query_registry,
        IncidentFilter(incident_id=0),
        max_key_bytes=len(full.keys.payload) - 1,
    )
    assert failed.availability is Availability.UNAVAILABLE
    assert failed.reason is QueryReason.KEY_BUDGET_EXCEEDED
    assert (
        failed.total_count == 1
        and failed.returned_count == 0
        and failed.next_cursor is None
    )
    assert all(len(view) == 0 for view in (*failed.keys, *failed.events.values()))


def test_repeat_evidence_does_not_inflate_queried_occurrence_counts(
    query_registry, incident_source
):
    repeated = query_registry.register(incident_source(1, 0)).registry
    initial = incident_query(query_registry)
    after = incident_query(repeated)
    assert initial.query_id == after.query_id
    assert after.columns["occurrence_count"].tolist() == [2, 2, 1]
    assert after.scope_observation_count == 5


def test_empty_and_unknown_registry_local_id_are_available_empty(query_registry):
    empty = incident_query(IncidentRegistry("e" * 32, POLICY))
    assert (
        empty.availability is Availability.AVAILABLE
        and empty.reason is QueryReason.NO_MATCH
    )
    assert empty.total_count == empty.returned_count == 0 and empty.next_cursor is None
    assert empty.event_total_count == 0
    absent = incident_query(
        query_registry, IncidentFilter(incident_id=99), view="observations"
    )
    assert absent.total_count == 0 and absent.reason is QueryReason.NO_MATCH


def test_exact_reopened_registry_continues_same_cursor(query_registry):
    first = incident_query(query_registry, limit=1)
    restored = IncidentRegistry.from_arrays(query_registry.export_arrays())
    page = incident_query(restored, limit=1, cursor=first.next_cursor)
    assert (
        page.columns["incident_id"].tolist() == [1] and page.query_id == first.query_id
    )


@pytest.mark.parametrize(
    "change", ["state", "view", "selector", "limit", "event-limit", "key-budget"]
)
def test_cursor_rejects_registry_updates_filters_views_and_budgets(
    query_registry, incident_source, change
):
    first = incident_query(query_registry, limit=1)
    registry, view, selector, limit, event_limit, budget = (
        query_registry,
        "episodes",
        None,
        1,
        1000,
        1048576,
    )
    if change == "state":
        registry = registry.register(incident_source(6, 12)).registry
    elif change == "view":
        view = "observations"
    elif change == "selector":
        selector = IncidentFilter(incident_id=1)
    elif change == "limit":
        limit = 2
    elif change == "event-limit":
        event_limit = 1
    else:
        budget = 99
    with pytest.raises(ValueError, match="stale query cursor"):
        incident_query(
            registry,
            selector,
            view=view,
            limit=limit,
            event_limit=event_limit,
            max_key_bytes=budget,
            cursor=first.next_cursor,
        )


@pytest.mark.parametrize(
    "arguments",
    [
        {"incident_id": True},
        {"incident_id": -1},
        {"incident_id": NULL_ID},
        {"source_namespace": ""},
        {"scope": "all"},
        {"source_namespace": "fixture", "scope": ""},
        {"artifact_id": 0},
        {"source_namespace": "fixture", "artifact_id": 0},
        {"source_namespace": 1},
    ],
)
def test_invalid_or_unqualified_incident_filters_fail(arguments):
    with pytest.raises(ValueError):
        IncidentFilter(**arguments)


@pytest.mark.parametrize(
    "options",
    [
        {"event_limit": 0},
        {"event_limit": True},
        {"event_limit": 100001},
        {"max_key_bytes": 0},
        {"max_key_bytes": True},
        {"max_key_bytes": NULL_ID + 1},
        {"view": "unknown"},
    ],
)
def test_invalid_related_reference_and_key_budgets_fail(query_registry, options):
    with pytest.raises(ValueError):
        incident_query(query_registry, **options)


@pytest.mark.parametrize("invalid", [object(), {}])
def test_incident_queries_require_registry_and_typed_filter(query_registry, invalid):
    with pytest.raises(TypeError, match="IncidentRegistry"):
        incident_query(invalid)
    with pytest.raises(TypeError, match="IncidentFilter"):
        incident_query(query_registry, invalid)
