from dataclasses import replace

import pytest

from pipewhy.compare import Reason, Status
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.lineage import CheckReason, CheckStatus, Evidence, EvidenceKind, check_copy
from pipewhy.model.tables import NULL_ID

EVIDENCE = Evidence(
    0, EvidenceKind.DECLARED, "fixture-adapter", "declarations-v1", True
)
EDGE = [(0, 1, 2, 0, 0, NULL_ID)]


@pytest.mark.parametrize(
    "value,status,content",
    [(42, CheckStatus.PASS, Status.SAME), (43, CheckStatus.FAIL, Status.CHANGED)],
)
def test_copy_checks_keep_content_and_selected_provenance_links(
    lineage_graph, observations, value, status, content
):
    graph = lineage_graph([2, 1], EDGE)
    data = observations([{"id": 2, "value": value}, {"id": 1}])
    result = check_copy(graph, data, 0, evidence=EVIDENCE)
    assert result.status is status and result.content_status is content
    assert result.reason is (
        CheckReason.MATCH if status is CheckStatus.PASS else CheckReason.DIFFERENT
    )
    assert result.content_reason is (
        Reason.NONE if content is Status.SAME else Reason.VALUE_CHANGED
    )
    assert result.graph is graph.context and result.data is data.context
    assert result.graph.source_version == "declarations-v1"
    assert result.data.source_version == "baseline-v1"
    assert result.source_id == 1 and result.target_id == 2
    assert (
        result.edge_id == 0
        and result.evidence_id == 0
        and result.transform_id == NULL_ID
    )
    assert result.source_observation_id == 101 and result.target_observation_id == 100
    assert result.source_observed_at_ns == 1001 and result.target_observed_at_ns == 1000
    assert result.evidence is EVIDENCE and not result.evidence.timing_known


@pytest.mark.parametrize(
    "evidence,reason",
    [
        (None, CheckReason.EVIDENCE_UNAVAILABLE),
        (
            replace(EVIDENCE, complete=False, diagnostics=("PARTIAL",)),
            CheckReason.EVIDENCE_INCOMPLETE,
        ),
        (
            replace(
                EVIDENCE,
                complete=False,
                producer=None,
                source_version=None,
                kind=EvidenceKind.UNKNOWN,
                diagnostics=("UNKNOWN_PROVENANCE",),
            ),
            CheckReason.EVIDENCE_INCOMPLETE,
        ),
    ],
)
def test_missing_provenance_does_not_erase_an_observed_content_difference(
    lineage_graph, observations, evidence, reason
):
    result = check_copy(
        lineage_graph([1, 2], EDGE),
        observations([{"id": 1}, {"id": 2, "value": 43}]),
        0,
        evidence=evidence,
    )
    assert result.status is CheckStatus.UNKNOWN
    assert result.reason is reason
    assert result.content_status is Status.CHANGED
    assert result.content_reason is Reason.VALUE_CHANGED


@pytest.mark.parametrize(
    "evidence,reason",
    [
        (replace(EVIDENCE, evidence_id=1), CheckReason.EVIDENCE_MISMATCH),
        (
            replace(EVIDENCE, source_version="different-declaration-version"),
            CheckReason.EVIDENCE_VERSION_MISMATCH,
        ),
    ],
)
def test_wrong_selected_evidence_is_incomparable_but_content_fact_is_retained(
    lineage_graph, observations, evidence, reason
):
    result = check_copy(
        lineage_graph([1, 2], EDGE),
        observations([{"id": 1}, {"id": 2}]),
        0,
        evidence=evidence,
    )
    assert result.status is CheckStatus.INCOMPARABLE and result.reason is reason
    assert result.content_status is Status.SAME


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"status": 2}, Reason.READ_ERROR),
        ({"status": 0}, Reason.NOT_CAPTURED),
        ({"complete": 0}, Reason.PARTIAL_READ),
    ],
)
@pytest.mark.parametrize("endpoint", [1, 2])
def test_copy_cannot_verify_failed_uncaptured_or_partial_endpoint_reads(
    lineage_graph, observations, changes, reason, endpoint
):
    rows = [
        dict(id=identifier, **changes) if identifier == endpoint else {"id": identifier}
        for identifier in (1, 2)
    ]
    result = check_copy(
        lineage_graph([1, 2], EDGE), observations(rows), 0, evidence=EVIDENCE
    )
    assert (
        result.status is CheckStatus.UNKNOWN
        and result.reason is CheckReason.DATA_UNKNOWN
    )
    assert result.content_status is Status.UNKNOWN and result.content_reason is reason


@pytest.mark.parametrize("identifiers", [[1], [2], []])
def test_missing_endpoint_observations_remain_unknown_and_unlinked(
    lineage_graph, observations, identifiers
):
    result = check_copy(
        lineage_graph([1, 2], EDGE),
        observations([{"id": identifier} for identifier in identifiers]),
        0,
        evidence=EVIDENCE,
    )
    assert result.status is CheckStatus.UNKNOWN
    assert result.content_reason is Reason.SELECTION_UNAVAILABLE
    if 1 not in identifiers:
        assert (
            result.source_observation_id == NULL_ID
            and result.source_observed_at_ns == 0
        )
    if 2 not in identifiers:
        assert (
            result.target_observation_id == NULL_ID
            and result.target_observed_at_ns == 0
        )


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"source_namespace": "other"}, Reason.NAMESPACE_MISMATCH),
        ({"scope": "other"}, Reason.SCOPE_MISMATCH),
    ],
)
def test_different_identity_scope_cannot_claim_matching_data_ids(
    lineage_graph, observations, changes, reason
):
    graph = lineage_graph([1, 2], EDGE)
    other = lineage_graph([1, 2], EDGE, context=replace(graph.context, **changes))
    result = check_copy(
        other, observations([{"id": 1}, {"id": 2}]), 0, evidence=EVIDENCE
    )
    assert (
        result.status is CheckStatus.INCOMPARABLE
        and result.reason is CheckReason.DATA_INCOMPARABLE
    )
    assert result.content_reason is reason
    assert result.source_observation_id == result.target_observation_id == NULL_ID


@pytest.mark.parametrize(
    "policy,reason",
    [
        ("algorithm", Reason.ALGORITHM_UNSUPPORTED),
        ("profile", Reason.PROFILE_UNSUPPORTED),
    ],
)
@pytest.mark.parametrize("evidence", [None, EVIDENCE])
def test_unsupported_content_policy_stays_incomparable(
    lineage_graph, observations, comparison_context, policy, reason, evidence
):
    context = (
        replace(comparison_context, algorithm_id="f" * 64)
        if policy == "algorithm"
        else replace(
            comparison_context,
            fingerprint=FingerprintContext(
                comparison_context.fingerprint.schema_id, "e" * 64
            ),
        )
    )
    data = observations([{"id": 1}, {"id": 2}], context=context)
    result = check_copy(lineage_graph([1, 2], EDGE), data, 0, evidence=evidence)
    assert result.status is CheckStatus.INCOMPARABLE
    assert result.content_reason is reason


def test_copy_checks_ignore_containment_and_preserve_unrelated_scope_uncertainty(
    lineage_graph, observations, comparison_context
):
    graph = lineage_graph([1, 2], EDGE)
    partial_graph = lineage_graph(
        [1, 2],
        EDGE,
        context=replace(
            graph.context, coverage="PARTIAL", failures=("OTHER_EDGES_UNAVAILABLE",)
        ),
    )
    context = replace(
        comparison_context,
        discovery_complete=False,
        capture_failures=("UNRELATED_READ_FAILED",),
    )
    data = observations(
        [{"id": 1, "parent": 10}, {"id": 2, "parent": 20}], context=context
    )
    result = check_copy(partial_graph, data, 0, evidence=EVIDENCE)
    assert result.status is CheckStatus.PASS and result.content_status is Status.SAME
    assert result.graph.failures == ("OTHER_EDGES_UNAVAILABLE",)
    assert not result.data.discovery_complete
    assert result.data.capture_failures == ("UNRELATED_READ_FAILED",)


def test_different_endpoint_levels_are_incomparable(
    lineage_graph, observations, comparison_context
):
    result = check_copy(
        lineage_graph([1, 2], EDGE),
        observations(
            [{"id": 1}, {"id": 2, "level": 2}],
            context=replace(comparison_context, resolution="record"),
        ),
        0,
        evidence=EVIDENCE,
    )
    assert result.content_status is Status.INCOMPARABLE
    assert result.content_reason is Reason.LEVEL_CHANGED


def test_ordered_copy_positions_require_the_same_original_offset(
    lineage_graph, observations, comparison_context
):
    context = replace(
        comparison_context,
        fingerprint=replace(comparison_context.fingerprint, mode=Mode.ORDERED),
    )
    result = check_copy(
        lineage_graph([1, 2], EDGE),
        observations([{"id": 1}, {"id": 2, "start": 7}], context=context),
        0,
        evidence=EVIDENCE,
    )
    assert result.status is CheckStatus.INCOMPARABLE
    assert result.content_reason is Reason.ORDERED_OFFSET_MISMATCH


@pytest.mark.parametrize("matches", [True, False])
def test_explicit_graph_snapshot_binding_is_checked(
    lineage_graph, observations, comparison_context, matches
):
    graph = lineage_graph([1, 2], EDGE)
    bound = lineage_graph(
        [1, 2],
        EDGE,
        context=replace(
            graph.context,
            snapshot_id=comparison_context.snapshot_id if matches else "b" * 32,
        ),
    )
    result = check_copy(
        bound, observations([{"id": 1}, {"id": 2}]), 0, evidence=EVIDENCE
    )
    assert result.content_status is Status.SAME
    assert result.status is (CheckStatus.PASS if matches else CheckStatus.INCOMPARABLE)
    if not matches:
        assert result.reason is CheckReason.SNAPSHOT_MISMATCH


@pytest.mark.parametrize("relation", [1, 2])
def test_transform_and_derived_edges_are_not_checked_as_copies(
    lineage_graph, observations, relation
):
    graph = lineage_graph([1, 2], [(0, 1, 2, relation, 0, 0)])
    result = check_copy(
        graph, observations([{"id": 1}, {"id": 2}]), 0, evidence=EVIDENCE
    )
    assert result.status is CheckStatus.INCOMPARABLE
    assert result.reason is CheckReason.RELATION_UNSUPPORTED


@pytest.mark.parametrize("invalid", [None, "edge", True, -1, NULL_ID])
def test_invalid_edge_selections_fail(lineage_graph, observations, invalid):
    with pytest.raises(ValueError, match="non-sentinel uint64"):
        check_copy(lineage_graph([1, 2], EDGE), observations([]), invalid)


def test_unknown_edge_and_invalid_api_objects_fail_explicitly(
    lineage_graph, observations
):
    graph, data = lineage_graph([1, 2], EDGE), observations([])
    with pytest.raises(KeyError, match="Unknown lineage edge"):
        check_copy(graph, data, 9)


@pytest.mark.parametrize("invalid", [None, "graph"])
def test_invalid_views_are_not_silently_compared(lineage_graph, observations, invalid):
    with pytest.raises(TypeError, match="validated graph and observation"):
        check_copy(invalid, observations([]), 0)
    with pytest.raises(TypeError, match="validated graph and observation"):
        check_copy(lineage_graph([1, 2], EDGE), invalid, 0)


@pytest.mark.parametrize("invalid", ["declared", {}])
def test_invalid_selected_metadata_is_rejected(lineage_graph, observations, invalid):
    with pytest.raises(TypeError, match="selected Evidence"):
        check_copy(lineage_graph([1, 2], EDGE), observations([]), 0, evidence=invalid)
