from dataclasses import replace
import json
from pathlib import Path

import pipewhy.lineage as lineage
from pipewhy.compare import Reason, Status
from pipewhy.model.tables import NULL_ID

FIXTURES = Path(__file__).parents[1] / "fixtures"
SCHEMA = json.loads((FIXTURES / "lineage_schema_v1.json").read_text())


def _wire_view(divergence, ranking, exposure, repeated):
    comparison = divergence.comparison.columns
    candidates = divergence.candidates
    return {
        "schema_version": lineage.ANALYSIS_SCHEMA_VERSION,
        "graph_coverage": divergence.graph.coverage,
        "graph_failures": list(divergence.graph.failures),
        "capture_failures": list(divergence.comparison.after.capture_failures),
        "candidates": [
            {
                "artifact_id": str(identifier),
                "before_observation_id": str(
                    comparison["before_observation_id"][
                        candidates["comparison_index"][row]
                    ]
                ),
                "after_observation_id": str(
                    comparison["after_observation_id"][
                        candidates["comparison_index"][row]
                    ]
                ),
                "flags": str(candidates["flags"][row]),
            }
            for row, identifier in enumerate(candidates["artifact_id"])
        ],
        "checks": [
            {
                "edge_id": str(check.edge_id),
                "status": check.status.name,
                "content_status": check.content_status.name,
                "evidence_kind": (
                    check.evidence.kind.name if check.evidence is not None else None
                ),
                "complete": (
                    check.evidence.complete if check.evidence is not None else False
                ),
                "timing_known": (
                    check.evidence.timing_known if check.evidence is not None else False
                ),
            }
            for check in divergence.checks
        ],
        "support_endpoints": [
            lineage.Endpoint(value).name for value in divergence.supports["endpoint"]
        ],
        "earliest_status": ranking.status.name,
        "earliest_artifact_ids": [
            str(candidates["artifact_id"][row])
            for row in ranking.earliest_candidate_indices
        ],
        "potential_count": str(exposure.potential_count),
        "observed_changed_count": str(exposure.observed_changed_count),
        "impact": [
            {
                "artifact_id": str(identifier),
                "status": Status(exposure.columns["status"][row]).name,
                "reason": Reason(exposure.columns["reason"][row]).name,
                "flags": str(exposure.columns["flags"][row]),
            }
            for row, identifier in enumerate(exposure.columns["artifact_id"])
        ],
        "registry_id": repeated.registry.registry_id,
        "repeat_flags": list(map(str, repeated.columns["flags"])),
        "incident_occurrence_counts": list(
            map(str, repeated.registry.episodes["occurrence_count"])
        ),
    }


def test_published_l1_version_codes_and_control_shapes_remain_compatible():
    assert SCHEMA["schema_version"] == lineage.ANALYSIS_SCHEMA_VERSION
    assert SCHEMA["null_id"] == str(NULL_ID)
    for name, values in SCHEMA["enums"].items():
        assert {
            member.name: member.value for member in getattr(lineage, name)
        } == values
    for name, fields in SCHEMA["result_fields"].items():
        assert list(getattr(lineage, name)._fields) == fields


def test_reference_consumer_preserves_uncertainty_roles_and_distinct_counts(
    lineage_graph, observations, after_context
):
    complete_graph = lineage_graph([1, 2, 3, 4], [])
    graph = lineage_graph(
        [1, 2, 3, 4],
        [(9, 1, 2, 0, 0, NULL_ID), (7, 2, 3, 1, 0, 0), (4, 2, 4, 0, 0, NULL_ID)],
        context=replace(
            complete_graph.context, coverage="PARTIAL", failures=("MISSING_BRANCH",)
        ),
    )
    before = observations([{"id": identifier} for identifier in range(1, 5)])
    after = observations(
        [
            {"id": identifier, "value": 43 if identifier == 2 else 42}
            for identifier in range(1, 5)
        ],
        context=replace(after_context, capture_failures=("UNRELATED_READ_FAILURE",)),
    )
    evidence = lineage.Evidence(
        0, lineage.EvidenceKind.DECLARED, "fixture", graph.context.source_version, True
    )
    checks = [
        lineage.check_copy(graph, after, edge, evidence=evidence) for edge in (9, 4)
    ]
    index = lineage.LineageIndex(graph)
    divergence = lineage.divergence_candidates(index, before, after, checks=checks)
    ranking = lineage.rank_earliest(divergence)
    exposure = lineage.impact(index, [1, 1], divergence=divergence)
    inputs = lineage.incident_observations(
        ranking, lineage.IncidentPolicy(10, "explicit-test-clock")
    )
    registered = lineage.IncidentRegistry("d" * 32, inputs.policy).register(inputs)
    repeated = lineage.IncidentRegistry.from_arrays(
        registered.registry.export_arrays()
    ).register(inputs)
    wire = _wire_view(divergence, ranking, exposure, repeated)
    assert json.loads(json.dumps(wire)) == json.loads(
        (FIXTURES / "lineage_consumer_v1.json").read_text()
    )
    assert repeated.input.ranking.divergence.comparison.before is before.context
    assert repeated.input.ranking.divergence.comparison.after is after.context
    assert repeated.input.ranking.divergence.checks[0].evidence is evidence
    assert (
        repeated.input.ranking.divergence.checks[0].data.fingerprint
        == after.context.fingerprint
    )
    for name, columns in {
        "candidates": divergence.candidates,
        "supports": divergence.supports,
        "earliest": ranking.columns,
        "impact": exposure.columns,
        "incident_observations": inputs.columns,
        "incident_assignments": repeated.columns,
        "episodes": repeated.registry.episodes,
        "incident_events": repeated.registry.observations,
    }.items():
        assert {key: values.format for key, values in columns.items()} == SCHEMA[
            "column_dtypes"
        ][name]


def test_published_clock_window_columns_match_real_bound_inputs(timed_candidates):
    divergence, windows = timed_candidates([(0, 1, 0, 1)])
    assert {name: values.format for name, values in windows.columns.items()} == SCHEMA[
        "column_dtypes"
    ]["windows"]
    assert (
        lineage.rank_earliest(divergence, windows).status
        is lineage.RankingStatus.UNIQUE_EARLIEST
    )
