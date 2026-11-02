"""Qualified captured conditions and divergence; no operation-clock inference."""

from pipewhy.cli.bundle import CapturedBundle
from pipewhy.lineage import (
    check_copy,
    check_transform,
    divergence_candidates,
    rank_earliest,
)
from pipewhy.lineage.graph import Relation
from pipewhy.lineage.timing import EarliestResult


def analyze_captures(before: CapturedBundle, after: CapturedBundle) -> EarliestResult:
    """Evaluate saved declarations against after data, then rank historical changes.

    Transform checks require retained historical C2 words; missing detail remains
    unknown. Capture timestamps are not supplied as data-operation windows.
    """
    graph = after.index.graph
    evidence = {item.evidence_id: item for item in after.evidence}
    rules = {item.transform_id: item for item in after.transforms}
    checks = []
    for row in after.index.edge_order:
        columns = graph.columns
        edge_id = columns["edge_id"][row]
        provenance = evidence.get(columns["evidence_id"][row])
        if columns["relation_id"][row] == Relation.TRANSFORM:
            check = check_transform(
                graph,
                after.observations,
                edge_id,
                rule=rules.get(columns["transform_id"][row]),
                source=after.retained(columns["source_id"][row]),
                target=after.retained(columns["target_id"][row]),
                evidence=provenance,
            ).check
        else:
            check = check_copy(graph, after.observations, edge_id, evidence=provenance)
        checks.append(check)
    divergence = divergence_candidates(
        after.index, before.observations, after.observations, checks=checks
    )
    return rank_earliest(divergence)
