import itertools
import json
from pathlib import Path

import pytest

from pipewhy import query
from pipewhy.compare import Availability, Status
from pipewhy.lineage import EvidenceKind
from pipewhy.model.tables import NULL_ID
from tests.helpers.query_pages import ConsumerPages

FIXTURES = Path(__file__).parents[1] / "fixtures"
SCHEMA = json.loads((FIXTURES / "query_schema_v1.json").read_text(encoding="utf-8"))


def _consume(pages: ConsumerPages):
    snapshot, diff, lineage, incident, exposure, integrity = pages
    analysis = incident.analysis.items[0]
    return {
        "snapshot": {
            "ids": list(map(str, snapshot.columns["artifact_id"])),
            "names": [snapshot.names.resolve(i) for i in snapshot.columns["name_id"]],
            "total": str(snapshot.total_count),
            "returned": str(snapshot.returned_count),
            "truncated": snapshot.truncated,
            "coverage": snapshot.metadata.coverage,
        },
        "diff": {
            "ids": list(map(str, diff.columns["artifact_id"])),
            "statuses": [Status(i).name for i in diff.columns["status"]],
            "names": [diff.names.resolve(i) for i in diff.artifact_name_ids],
            "total": str(diff.total_count),
            "truncated": diff.truncated,
            "requested_resolution": diff.requested_resolution,
            "capture_failures": list(diff.after.capture_failures),
        },
        "lineage": {
            "edge_ids": list(map(str, lineage.columns["edge_id"])),
            "node_ids": list(map(str, lineage.node_ids)),
            "total_edges": str(lineage.total_count),
            "total_nodes": str(lineage.total_node_count),
            "truncated": lineage.truncated,
            "coverage": lineage.graph.coverage,
            "failures": list(lineage.graph.failures),
            "evidence_kind": EvidenceKind(lineage.evidence[0].kind).name,
            "evidence_complete": lineage.evidence[0].complete,
            "operation_timing_known": lineage.evidence[0].timing_known,
        },
        "incident": {
            "registry_id": incident.registry_id,
            "incident_ids": list(map(str, incident.columns["incident_id"])),
            "scope_episodes": str(incident.scope_episode_count),
            "scope_observations": str(incident.scope_observation_count),
            "occurrences": list(map(str, incident.columns["occurrence_count"])),
            "anchor_valid": list(map(str, incident.columns["anchor_valid"])),
            "event_flags": list(map(str, incident.events["flags"])),
            "truncated": incident.truncated,
            "analysis_available": str(incident.analysis_availability),
            "candidate_ids": list(map(str, analysis.candidate["artifact_id"])),
            "candidate_flags": list(map(str, analysis.candidate["flags"])),
            "ranking_status": analysis.ranking_status.name,
            "clock_domain": analysis.clock_domain,
            "support_ids": [str(check.edge_id) for check in analysis.checks],
            "support_status": analysis.checks[0].status.name,
            "support_content_status": analysis.checks[0].content_status.name,
            "support_total": str(analysis.support_total_count),
            "supports_truncated": analysis.supports_truncated,
            "snapshot_pair": json.loads(
                incident.keys.resolve(incident.events["observation_key_id"][0])
            )[2:4],
        },
        "impact": {
            "ids": list(map(str, exposure.columns["artifact_id"])),
            "flags": list(map(str, exposure.columns["flags"])),
            "total_potential": str(exposure.scope_potential_count),
            "total_observed_changed": str(exposure.scope_observed_changed_count),
            "total_without_observation": str(exposure.scope_without_observation_count),
            "truncated": exposure.truncated,
            "observed_available": str(exposure.observed_availability),
            "coverage": exposure.graph.coverage,
            "capture_failures": (
                list(exposure.after.capture_failures)
                if exposure.after is not None
                else []
            ),
        },
        "integrity": {
            "metric_names": list(integrity.metric_names),
            "values": list(map(str, integrity.columns["value"])),
            "denominators": list(map(str, integrity.columns["denominator"])),
            "available": list(integrity.columns["available"]),
            "total_metrics": str(integrity.total_count),
            "truncated": integrity.truncated,
            "capture_failures": list(integrity.after.capture_failures),
        },
    }


def test_published_query_version_enums_and_result_fields():
    assert SCHEMA["schema_version"] == query.QUERY_SCHEMA_VERSION
    assert SCHEMA["null_id"] == str(NULL_ID)
    assert SCHEMA["availability"] == {item.name: item.value for item in Availability}
    for name, values in SCHEMA["enums"].items():
        assert {item.name: item.value for item in getattr(query, name)} == values
    for name, fields in SCHEMA["result_fields"].items():
        assert list(getattr(query, name)._fields) == fields


def _assert_table(columns, schema):
    assert set(columns) == set(schema)
    for name, values in columns.items():
        assert values.readonly and type(values.obj) is bytes
        assert values.format in ("B", "Q")
        assert values.itemsize == (1 if values.format == "B" else 8)
        assert ("uint8" if values.format == "B" else "uint64") == schema[name]
        assert values.ndim == 1 and values.c_contiguous


def test_all_six_selected_family_tables_follow_portable_contract(consumer_queries):
    for page in consumer_queries.pages:
        assert page.schema_version == SCHEMA["schema_version"]
        _assert_table(page.columns, SCHEMA["tables"][page.family])
        assert page.returned_count <= page.limit and page.truncated
        assert len(page.query_id) == 64 and len(bytes.fromhex(page.query_id)) == 32
    _assert_table(
        consumer_queries.pages.incident.events, SCHEMA["tables"]["incident_events"]
    )
    _assert_table(
        consumer_queries.observations.columns, SCHEMA["tables"]["incident_observations"]
    )
    for names in (
        consumer_queries.pages.snapshot.names,
        consumer_queries.pages.diff.names,
        consumer_queries.pages.lineage.names,
        consumer_queries.pages.incident.keys,
        consumer_queries.pages.impact.names,
    ):
        _assert_table(names._asdict(), SCHEMA["tables"]["selected_text"])


def test_reference_consumer_needs_only_selected_pages(consumer_queries):
    expected = json.loads(
        (FIXTURES / "query_consumer_v1.json").read_text(encoding="utf-8")
    )
    assert _consume(consumer_queries.pages) == expected


@pytest.mark.parametrize(
    "source,target",
    [(a, b) for a, b in itertools.product(range(6), repeat=2) if a != b],
)
def test_cross_family_cursors_reject_without_restart(consumer_queries, source, target):
    with pytest.raises(ValueError, match="stale query"):
        consumer_queries.resume[target](consumer_queries.pages[source].next_cursor)


def test_each_family_resumes_its_bound_source(consumer_queries):
    for page, resume in zip(
        consumer_queries.pages, consumer_queries.resume, strict=True
    ):
        resumed = resume(page.next_cursor)
        assert getattr(resumed, "start") == page.returned_count


def test_decimal_text_consumer_preserves_ids_above_json_float_precision(catalog):
    identifier = (1 << 63) + 1
    page = query.snapshot_query(catalog([(identifier, NULL_ID, "large")]))
    assert list(map(str, page.columns["artifact_id"])) == ["9223372036854775809"]
