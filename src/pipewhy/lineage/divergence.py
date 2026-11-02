"""Join direct historical content changes to selected endpoint check evidence."""

from array import array
from bisect import bisect_left
from collections.abc import Iterable, Mapping
from enum import IntEnum, IntFlag
from typing import NamedTuple

from pipewhy.compare.classify import classify
from pipewhy.compare.context import Reason
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.compare.results import ComparisonResult, Status, freeze_columns
from pipewhy.lineage.checks import CheckStatus, EdgeCheck
from pipewhy.lineage.graph import LineageContext
from pipewhy.lineage.index import LineageIndex
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID


class CandidateFlags(IntFlag):
    INCOMING_FAILED = 1 << 0
    INCOMING_PASSED = 1 << 1
    INCOMING_UNKNOWN = 1 << 2
    INCOMING_INCOMPARABLE = 1 << 3
    OUTGOING_FAILED = 1 << 4
    NO_INCOMING_CHECK = 1 << 5
    OUTSIDE_GRAPH = 1 << 6
    GRAPH_INCOMPLETE = 1 << 7
    UNCHECKED_INCOMING = 1 << 8


class Endpoint(IntEnum):
    SOURCE = 0
    TARGET = 1


class DivergenceResult(NamedTuple):
    graph: LineageContext
    comparison: ComparisonResult
    checks: tuple[EdgeCheck, ...]
    candidates: Mapping[str, memoryview]
    supports: Mapping[str, memoryview]


def _validate_checks(index, after, checks):
    graph = index.graph
    edge_rows = array(
        "Q", sorted(range(graph.edge_count), key=graph.columns["edge_id"].__getitem__)
    )
    edge_ids = array("Q", (graph.columns["edge_id"][row] for row in edge_rows))
    selected_ids = array("Q")
    for check in checks:
        if type(check) is not EdgeCheck:
            raise TypeError("Divergence evidence requires selected EdgeCheck results")
        require_id(check.edge_id, "Checked edge")
        if check.graph != graph.context or check.data != after.context:
            raise ValueError(
                "Divergence checks must bind this graph and after snapshot"
            )
        if type(check.status) is not CheckStatus:
            raise ValueError("Divergence checks require a CheckStatus enum")
        position = bisect_left(edge_ids, check.edge_id)
        if position == len(edge_ids) or edge_ids[position] != check.edge_id:
            raise ValueError("Checked edge is outside this graph")
        row = edge_rows[position]
        for name in ("source_id", "target_id", "evidence_id", "transform_id"):
            if getattr(check, name) != graph.columns[name][row]:
                raise ValueError("Checked edge references differ from this graph")
        for endpoint in ("source", "target"):
            data_row = after._position(getattr(check, endpoint + "_id"))
            observation = (
                after.columns["observation_id"][data_row]
                if data_row != NULL_ID
                else NULL_ID
            )
            timestamp = (
                after.columns["observed_at_ns"][data_row] if data_row != NULL_ID else 0
            )
            if (
                getattr(check, endpoint + "_observation_id") != observation
                or getattr(check, endpoint + "_observed_at_ns") != timestamp
            ):
                raise ValueError(
                    "Checked endpoint observations differ from this snapshot"
                )
        selected_ids.append(check.edge_id)
    selected_ids = array("Q", sorted(selected_ids))
    if any(left == right for left, right in zip(selected_ids, selected_ids[1:])):
        raise ValueError(
            "Supply at most one selected check per edge and after snapshot"
        )


def divergence_candidates(
    index: LineageIndex,
    before: ArtifactObservations,
    after: ArtifactObservations,
    *,
    checks: Iterable[EdgeCheck] = (),
) -> DivergenceResult:
    """Return observed content changes and their check links, without causal ranking.

    All direct comparison rows, including uncertain/excluded rows, remain available.
    Checks must come from this graph and the after snapshot. Their endpoint roles
    distinguish a changed source from a changed target of the same failed condition.
    """
    if type(index) is not LineageIndex or any(
        type(view) is not ArtifactObservations for view in (before, after)
    ):
        raise TypeError("Divergence requires a LineageIndex and validated observations")
    graph = index.graph
    if (
        graph.context.source_namespace != after.context.source_namespace
        or graph.context.scope != after.context.scope
        or (
            graph.context.snapshot_id is not None
            and graph.context.snapshot_id != after.context.snapshot_id
        )
    ):
        raise ValueError(
            "Lineage scope/snapshot must bind the after observation context"
        )
    selected = tuple(checks)
    _validate_checks(index, after, selected)
    comparison = classify(before, after)
    candidates = {
        name: array("Q")
        for name in (
            "artifact_id",
            "comparison_index",
            "incoming_edge_count",
            "incoming_check_count",
            "incoming_failed_count",
            "outgoing_failed_count",
            "flags",
        )
    }
    for row, (identifier, status, reason) in enumerate(
        zip(
            comparison.columns["artifact_id"],
            comparison.columns["status"],
            comparison.columns["reason"],
            strict=True,
        )
    ):
        if status != Status.CHANGED or reason != Reason.VALUE_CHANGED:
            continue
        vertex = bisect_left(graph.sorted_ids, identifier)
        flags = CandidateFlags(0)
        incoming = 0
        if vertex == len(graph.sorted_ids) or graph.sorted_ids[vertex] != identifier:
            flags |= CandidateFlags.OUTSIDE_GRAPH
        else:
            incoming = index.reverse.offsets[vertex + 1] - index.reverse.offsets[vertex]
        if graph.context.coverage != "COMPLETE_WITHIN_SCOPE":
            flags |= CandidateFlags.GRAPH_INCOMPLETE
        for name, value in zip(
            candidates, (identifier, row, incoming, 0, 0, 0, flags), strict=True
        ):
            candidates[name].append(value)
    supports = {
        name: array("Q") for name in ("candidate_index", "check_index", "endpoint")
    }
    incoming_flags = {
        CheckStatus.FAIL: CandidateFlags.INCOMING_FAILED,
        CheckStatus.PASS: CandidateFlags.INCOMING_PASSED,
        CheckStatus.UNKNOWN: CandidateFlags.INCOMING_UNKNOWN,
        CheckStatus.INCOMPARABLE: CandidateFlags.INCOMING_INCOMPARABLE,
    }
    identifiers = candidates["artifact_id"]
    for check_index, check in enumerate(selected):
        for endpoint, identifier in (
            (Endpoint.SOURCE, check.source_id),
            (Endpoint.TARGET, check.target_id),
        ):
            row = bisect_left(identifiers, identifier)
            if row == len(identifiers) or identifiers[row] != identifier:
                continue
            for name, value in zip(supports, (row, check_index, endpoint), strict=True):
                supports[name].append(value)
            if endpoint is Endpoint.TARGET:
                candidates["incoming_check_count"][row] += 1
                candidates["flags"][row] |= incoming_flags[check.status]
                if check.status is CheckStatus.FAIL:
                    candidates["incoming_failed_count"][row] += 1
            elif check.status is CheckStatus.FAIL:
                candidates["outgoing_failed_count"][row] += 1
                candidates["flags"][row] |= CandidateFlags.OUTGOING_FAILED
    for row, count in enumerate(candidates["incoming_check_count"]):
        if count == 0:
            candidates["flags"][row] |= CandidateFlags.NO_INCOMING_CHECK
        if count < candidates["incoming_edge_count"][row]:
            candidates["flags"][row] |= CandidateFlags.UNCHECKED_INCOMING
    return DivergenceResult(
        graph.context,
        comparison,
        selected,
        freeze_columns(candidates),
        freeze_columns(supports),
    )
