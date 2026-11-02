from collections.abc import Callable
from dataclasses import replace
from typing import NamedTuple

import pytest

from pipewhy import query
from pipewhy.lineage import (
    Evidence,
    EvidenceKind,
    IncidentPolicy,
    IncidentRegistry,
    LineageIndex,
    check_copy,
    divergence_candidates,
    impact,
    incident_observations,
    rank_earliest,
)
from pipewhy.model.tables import NULL_ID


class ConsumerPages(NamedTuple):
    snapshot: query.SnapshotPage
    diff: query.DiffPage
    lineage: query.LineagePage
    incident: query.IncidentPage
    impact: query.ImpactPage
    integrity: query.IntegrityPage


class ConsumerQueries(NamedTuple):
    pages: ConsumerPages
    resume: tuple[Callable[[str | None], object], ...]
    observations: query.IncidentPage


@pytest.fixture
def consumer_queries(
    lineage_graph, observations, after_context, catalog, incident_source
):
    base = lineage_graph([1, 2, 3], [])
    index = LineageIndex(
        lineage_graph(
            [1, 2, 3],
            [(9, 1, 2, 0, 0, NULL_ID), (4, 2, 3, 0, 0, NULL_ID)],
            context=replace(
                base.context, coverage="PARTIAL", failures=("MISSING_BRANCH",)
            ),
        )
    )
    before = observations([{"id": 1}, {"id": 2}, {"id": 3}])
    after = observations(
        [{"id": 1}, {"id": 2, "value": 43}, {"id": 3, "status": 2}],
        context=replace(after_context, capture_failures=("3:READ_FAILED",)),
    )
    evidence = (Evidence(0, EvidenceKind.DECLARED, "fixture", "declarations-v1", True),)
    checks = tuple(
        check_copy(index.graph, after, edge, evidence=evidence[0]) for edge in (9, 4)
    )
    divergence = divergence_candidates(index, before, after, checks=checks)
    source = incident_observations(
        rank_earliest(divergence), IncidentPolicy(10, "capture-clock")
    )
    sources = (source, incident_source(1), incident_source(2, 10))
    registry = IncidentRegistry("d" * 32, source.policy)
    for selected in sources:
        registry = registry.register(selected).registry
    registry = (
        IncidentRegistry.from_arrays(registry.export_arrays()).register(source).registry
    )
    exposure = impact(index, [1], divergence=divergence)
    names = catalog([(1, NULL_ID, "A"), (2, 1, "B"), (3, 1, "C")])

    def snapshot_page(cursor):
        return query.snapshot_query(names, limit=2, cursor=cursor)

    def diff_page(cursor):
        return query.diff_query(
            divergence.comparison, catalog=names, limit=2, cursor=cursor
        )

    def lineage_page(cursor):
        return query.lineage_query(
            index,
            query.ArtifactSelector(artifact_id=1),
            depth=None,
            evidence=evidence,
            catalog=names,
            limit=1,
            cursor=cursor,
        )

    def incident_page(cursor):
        return query.incident_query(
            registry,
            sources=sources,
            limit=1,
            event_limit=1,
            support_limit=1,
            cursor=cursor,
        )

    def impact_page(cursor):
        return query.impact_query(exposure, catalog=names, limit=1, cursor=cursor)

    def integrity_page(cursor):
        return query.integrity_query(
            divergence.comparison,
            registry=registry,
            impact_result=exposure,
            limit=2,
            cursor=cursor,
        )

    return ConsumerQueries(
        ConsumerPages(
            snapshot_page(None),
            diff_page(None),
            lineage_page(None),
            incident_page(None),
            impact_page(None),
            integrity_page(None),
        ),
        (
            snapshot_page,
            diff_page,
            lineage_page,
            incident_page,
            impact_page,
            integrity_page,
        ),
        query.incident_query(registry, sources=sources, view="observations", limit=1),
    )
