import json

import pytest

from pipewhy.compare import Availability
from pipewhy.export import (
    ConditionCounts,
    RegistryState,
    WhyResult,
    json_result,
    json_why_result,
    text_why_result,
)
from pipewhy.lineage import RankingStatus
from pipewhy.model.tables import NULL_ID
from pipewhy.query import QueryReason


@pytest.fixture
def explanation(consumer_queries):
    pages = consumer_queries.pages
    return WhyResult(
        Availability.AVAILABLE,
        QueryReason.NONE,
        2,
        None,
        pages.diff,
        pages.incident,
        pages.impact,
        RankingStatus.UNKNOWN,
        1,
        1,
        "captured-graph",
        ConditionCounts(0, 2, 1, 0),
        RegistryState(
            pages.incident.registry_id, "transient", None, None, 3, 3, "a" * 64
        ),
    )


def test_why_json_keeps_all_three_selected_c7_pages_and_exact_qualified_metadata(
    explanation,
):
    document = json.loads(json_why_result(explanation))
    assert document["format"] == "pipewhy.result" and document["version"] == "1.0"
    assert document["family"] == "why" and document["query_schema_version"] == "1.0"
    body = document["result"]
    for name in ("comparison", "incidents", "impact"):
        assert (
            body[name] == json.loads(json_result(getattr(explanation, name)))["result"]
        )
    assert body["scope_ranking_status"] == int(RankingStatus.UNKNOWN)
    assert (
        body["scope_candidate_count"] == body["scope_earliest_candidate_count"] == "1"
    )
    assert body["conditions"] == {
        "passed": "0",
        "failed": "2",
        "unknown": "1",
        "incomparable": "0",
    }
    assert body["registry"]["persistence"] == "transient"
    assert body["registry"]["saved_snapshot_id"] is None
    assert body["analysis_scope"] == "current-capture-pair"
    assert not hasattr(explanation, "source")


def test_why_text_keeps_readable_qualifiers_and_explicit_persistence(explanation):
    text = text_why_result(explanation)
    assert "PIPEWHY WHY | AVAILABLE | NONE" in text
    assert "earliest UNKNOWN" in text
    assert 'registry.persistence = "transient"' in text
    assert "Selected comparison" in text and "Selected incident evidence" in text
    assert "Selected potential and observed impact" in text
    assert "VALUE_CHANGED" in text and 'conditions.unknown = "1"' in text
    assert "scope_candidate_count" in text


def test_unavailable_selection_never_looks_like_a_complete_empty_explanation(
    explanation,
):
    missing = explanation._replace(
        availability=Availability.UNAVAILABLE,
        reason=QueryReason.SELECTION_UNAVAILABLE,
        selected_artifact_id=NULL_ID,
        incidents=None,
        impact=None,
        conditions=None,
    )
    body = json.loads(json_why_result(missing))["result"]
    assert body["selected_artifact_id"] == str(NULL_ID)
    assert body["incidents"] is body["impact"] is body["conditions"] is None
    assert body["availability"] == "UNAVAILABLE"
    text = text_why_result(missing)
    assert "Selection unavailable" in text and "SELECTION_UNAVAILABLE" in text


@pytest.mark.parametrize(
    "persistence,base,saved",
    [("saved", "c" * 32, "d" * 32), ("derived-unsaved", "c" * 32, None)],
)
def test_registry_identity_does_not_replace_explicit_durability_fields(
    explanation, persistence, base, saved
):
    result = explanation._replace(
        registry=explanation.registry._replace(
            persistence=persistence, base_snapshot_id=base, saved_snapshot_id=saved
        )
    )
    metadata = json.loads(json_why_result(result))["result"]["registry"]
    assert metadata["persistence"] == persistence
    assert (
        metadata["base_snapshot_id"] == base and metadata["saved_snapshot_id"] == saved
    )
    assert metadata["registry_id"] == result.incidents.registry_id


def test_one_text_budget_covers_all_composed_pages_and_exact_boundary(explanation):
    full = text_why_result(explanation, width=40, ascii_only=True)
    assert all(len(line) <= 40 for line in full.splitlines())
    size = len(full.encode("utf-8"))
    assert (
        text_why_result(explanation, width=40, ascii_only=True, max_bytes=size) == full
    )
    with pytest.raises(ValueError, match="max_bytes"):
        text_why_result(explanation, width=40, ascii_only=True, max_bytes=size - 1)


@pytest.mark.parametrize("renderer", [json_why_result, text_why_result])
def test_why_renderers_reject_unselected_unsupported_roots(renderer):
    with pytest.raises(TypeError, match="selected WhyResult"):
        renderer(object())
