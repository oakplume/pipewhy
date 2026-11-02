"""Check captured copy content independently from provenance confidence."""

from enum import IntEnum, StrEnum
from typing import NamedTuple

from pipewhy.compare.classify import _compare_content
from pipewhy.compare.context import ComparisonContext, Reason, eligibility
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import Status
from pipewhy.lineage.evidence import Evidence
from pipewhy.lineage.graph import LineageContext, LineageGraph, Relation
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID


class CheckStatus(IntEnum):
    PASS = 0
    FAIL = 1
    UNKNOWN = 2
    INCOMPARABLE = 3


class CheckReason(StrEnum):
    MATCH = "MATCH"
    DIFFERENT = "DIFFERENT"
    DATA_UNKNOWN = "DATA_UNKNOWN"
    DATA_INCOMPARABLE = "DATA_INCOMPARABLE"
    EVIDENCE_UNAVAILABLE = "EVIDENCE_UNAVAILABLE"
    EVIDENCE_INCOMPLETE = "EVIDENCE_INCOMPLETE"
    EVIDENCE_MISMATCH = "EVIDENCE_MISMATCH"
    EVIDENCE_VERSION_MISMATCH = "EVIDENCE_VERSION_MISMATCH"
    SNAPSHOT_MISMATCH = "SNAPSHOT_MISMATCH"
    RELATION_UNSUPPORTED = "RELATION_UNSUPPORTED"
    TRANSFORM_UNAVAILABLE = "TRANSFORM_UNAVAILABLE"
    TRANSFORM_UNSUPPORTED = "TRANSFORM_UNSUPPORTED"
    TRANSFORM_MISMATCH = "TRANSFORM_MISMATCH"
    DETAILS_UNAVAILABLE = "DETAILS_UNAVAILABLE"
    DETAILS_INCOMPARABLE = "DETAILS_INCOMPARABLE"


class EdgeCheck(NamedTuple):
    graph: LineageContext
    data: ComparisonContext
    edge_id: int
    source_id: int
    target_id: int
    evidence_id: int
    transform_id: int
    source_observation_id: int
    target_observation_id: int
    source_observed_at_ns: int
    target_observed_at_ns: int
    status: CheckStatus
    reason: CheckReason
    content_status: Status
    content_reason: Reason
    evidence: Evidence | None


def _edge_position(graph, edge_id):
    require_id(edge_id, "Edge selection")
    for row, identifier in enumerate(graph.columns["edge_id"]):
        if identifier == edge_id:
            return row
    raise KeyError(f"Unknown lineage edge {edge_id}")


def _content(graph, observations, source, target):
    if graph.context.source_namespace != observations.context.source_namespace:
        return Status.INCOMPARABLE, Reason.NAMESPACE_MISMATCH, NULL_ID, NULL_ID
    if graph.context.scope != observations.context.scope:
        return Status.INCOMPARABLE, Reason.SCOPE_MISMATCH, NULL_ID, NULL_ID
    left, right = observations._position(source), observations._position(target)
    context_reason = eligibility(observations.context, observations.context)
    if context_reason is not Reason.NONE:
        return Status.INCOMPARABLE, context_reason, left, right
    if left == NULL_ID or right == NULL_ID:
        return Status.UNKNOWN, Reason.SELECTION_UNAVAILABLE, left, right
    if observations.columns["level"][left] != observations.columns["level"][right]:
        return Status.INCOMPARABLE, Reason.LEVEL_CHANGED, left, right
    status, reason = _compare_content(observations, observations, left, right)
    return status, reason, left, right


def _verdict(graph, observations, row, evidence, status, *, relation=Relation.COPY):
    if graph.columns["relation_id"][row] != relation:
        return CheckStatus.INCOMPARABLE, CheckReason.RELATION_UNSUPPORTED
    if (
        graph.context.snapshot_id is not None
        and graph.context.snapshot_id != observations.context.snapshot_id
    ):
        return CheckStatus.INCOMPARABLE, CheckReason.SNAPSHOT_MISMATCH
    if evidence is not None:
        if evidence.evidence_id != graph.columns["evidence_id"][row]:
            return CheckStatus.INCOMPARABLE, CheckReason.EVIDENCE_MISMATCH
        if (
            evidence.source_version is not None
            and evidence.source_version != graph.context.source_version
        ):
            return CheckStatus.INCOMPARABLE, CheckReason.EVIDENCE_VERSION_MISMATCH
    if status is Status.INCOMPARABLE:
        return CheckStatus.INCOMPARABLE, CheckReason.DATA_INCOMPARABLE
    if evidence is None:
        return CheckStatus.UNKNOWN, CheckReason.EVIDENCE_UNAVAILABLE
    if not evidence.complete:
        return CheckStatus.UNKNOWN, CheckReason.EVIDENCE_INCOMPLETE
    if status is Status.UNKNOWN:
        return CheckStatus.UNKNOWN, CheckReason.DATA_UNKNOWN
    return (
        (CheckStatus.PASS, CheckReason.MATCH)
        if status is Status.SAME
        else (CheckStatus.FAIL, CheckReason.DIFFERENT)
    )


def _check_inputs(graph, observations, evidence):
    if (
        type(graph) is not LineageGraph
        or type(observations) is not ArtifactObservations
    ):
        raise TypeError("Lineage checks require validated graph and observation views")
    if evidence is not None and type(evidence) is not Evidence:
        raise TypeError("Lineage checks require selected Evidence metadata or None")


def _edge_check(
    graph,
    observations,
    row,
    evidence,
    content_status,
    content_reason,
    left,
    right,
    status,
    reason,
):
    return EdgeCheck(
        graph.context,
        observations.context,
        graph.columns["edge_id"][row],
        graph.columns["source_id"][row],
        graph.columns["target_id"][row],
        graph.columns["evidence_id"][row],
        graph.columns["transform_id"][row],
        observations.columns["observation_id"][left] if left != NULL_ID else NULL_ID,
        observations.columns["observation_id"][right] if right != NULL_ID else NULL_ID,
        observations.columns["observed_at_ns"][left] if left != NULL_ID else 0,
        observations.columns["observed_at_ns"][right] if right != NULL_ID else 0,
        status,
        reason,
        content_status,
        content_reason,
        evidence,
    )


def check_copy(
    graph: LineageGraph,
    observations: ArtifactObservations,
    edge_id: int,
    *,
    evidence: Evidence | None = None,
) -> EdgeCheck:
    """Return captured content facts and a separate evidence-qualified copy condition."""
    _check_inputs(graph, observations, evidence)
    row = _edge_position(graph, edge_id)
    source, target = graph.columns["source_id"][row], graph.columns["target_id"][row]
    content_status, content_reason, left, right = _content(
        graph, observations, source, target
    )
    status, reason = _verdict(graph, observations, row, evidence, content_status)
    return _edge_check(
        graph,
        observations,
        row,
        evidence,
        content_status,
        content_reason,
        left,
        right,
        status,
        reason,
    )
