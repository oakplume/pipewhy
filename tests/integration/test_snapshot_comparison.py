from array import array
from collections.abc import Buffer
import csv
from hashlib import sha256
import json
from io import StringIO
from pathlib import Path

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.compare import (
    ArtifactObservations,
    Availability,
    ComparisonContext,
    Status,
    compare,
)
from pipewhy.compare.observations import BYTE_COLUMNS, ROW_COLUMNS
from pipewhy.fingerprint.cpu import fingerprint_batches
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import fingerprint
from pipewhy.export import (
    csv_result,
    json_result,
    json_receipt,
    text_result,
    text_receipt,
    hierarchy_text,
    graph_text,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.lineage import (
    CandidateFlags,
    CheckStatus,
    Endpoint,
    IncidentPolicy,
    IncidentFlags,
    IncidentRegistry,
    Evidence,
    EvidenceKind,
    LineageContext,
    LineageGraph,
    LineageIndex,
    RankingStatus,
    check_copy,
    divergence_candidates,
    impact,
    incident_observations,
    rank_earliest,
)
from pipewhy.normalize.records import EncodedRecord
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from tests.helpers.local_records import captured_record_batches as _batches
from pipewhy.query import (
    ArtifactCatalog,
    ArtifactSelector,
    IncidentView,
    diff_query,
    incident_query,
    impact_query,
    integrity_query,
    IntegrityMetric,
    QueryReason,
    snapshot_query,
    lineage_query,
)


def _reference_records(read):
    for batch in _batches(read):
        for offset, length in zip(
            memoryview(batch.offsets), memoryview(batch.lengths), strict=True
        ):
            yield EncodedRecord(
                batch.profile_id,
                array("Q", memoryview(batch.words)[offset : offset + length]),
            )


def _capture(adapter, store, version, identifier, batch_size, backend):
    context = FingerprintContext(
        sha256(
            b"C4: field 0=uint64 row_id; field 1=int cents or decimal dollars"
        ).hexdigest()
    )
    columns = {
        name: array("B" if name in BYTE_COLUMNS else "Q") for name in ROW_COLUMNS
    }
    columns["fingerprint_words"] = array("Q")
    discovery = adapter.discover(batch_size=batch_size)
    artifact_columns = {
        name: array("B" if name == "kind_id" else "Q")
        for name in ("artifact_id", "parent_id", "kind_id", "name_id")
    }
    expected_records = returned_records = 0
    failures = []
    for batch in discovery.batches:
        for name, values in batch.items():
            artifact_columns[name].extend(values)
        for row, artifact in enumerate(batch["artifact_id"]):
            level = batch["kind_id"][row]
            payload = array("Q")
            status = complete = 0
            observation, timestamp = NULL_ID, 0
            if level:
                read = adapter.read(artifact, version, batch_size=batch_size)
                assert read.expected_records is not None
                expected_records += read.expected_records
                returned_records += read.returned_records
                observation, timestamp = 100 + artifact, 1000 + artifact
                complete = int(read.status == "COMPLETE")
                status = 1 if complete else 2
                if not complete:
                    failures.append(f"{artifact}:{read.reason}")
                else:
                    expected = fingerprint(_reference_records(read), context)
                    state = (
                        fingerprint_batches(_batches(read), context, partitions=2)
                        if backend == "cpu"
                        else expected
                    )
                    assert state == expected
                    payload = state.words
            columns["artifact_id"].append(artifact)
            columns["parent_id"].append(batch["parent_id"][row])
            columns["level"].append(level)
            columns["observation_id"].append(observation)
            columns["observed_at_ns"].append(timestamp)
            columns["observation_status"].append(status)
            columns["read_complete"].append(complete)
            columns["fingerprint_offset"].append(len(columns["fingerprint_words"]))
            columns["fingerprint_length"].append(len(payload))
            columns["fingerprint_words"].extend(payload)
    metadata = SnapshotMetadata(
        identifier,
        discovery.namespace,
        version,
        adapter.capabilities().consistency,
        str(discovery.scope),
        1,
        2,
        context,
        "dataset",
        "PARTIAL" if failures else "COMPLETE",
        expected_records,
        returned_records,
        tuple(failures),
    )
    arrays: dict[str, Buffer] = {
        f"c6_{name}": values for name, values in columns.items()
    }
    arrays["discovery_complete"] = array("B", [int(discovery.coverage == "COMPLETE")])
    arrays.update({"c1_" + name: values for name, values in artifact_columns.items()})
    arrays.update(
        {
            name: values
            for name, values in zip(
                ("names_payload", "names_offsets", "names_lengths"),
                discovery.labels,
                strict=True,
            )
        }
    )
    store.publish(metadata, arrays)
    reopened = store.open(identifier)
    return ArtifactObservations(
        ComparisonContext.from_metadata(
            reopened.metadata,
            discovery_complete=bool(reopened.arrays["discovery_complete"][0]),
        ),
        {name: reopened.arrays[f"c6_{name}"] for name in columns},
    )


@pytest.mark.parametrize("batch_size", [1, 100])
@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize(
    "version,statuses,overall",
    [
        ("baseline-v1", [Status.SAME] * 5, Status.SAME),
        (
            "mutation-v1",
            [Status.CHANGED, Status.SAME, Status.CHANGED, Status.SAME, Status.SAME],
            Status.CHANGED,
        ),
        (
            "missing-v1",
            [Status.UNKNOWN, Status.SAME, Status.SAME, Status.UNKNOWN, Status.SAME],
            Status.UNKNOWN,
        ),
    ],
)
def test_fixture_reads_fingerprints_and_saved_snapshots_produce_expected_comparisons(
    tmp_path, version, statuses, overall, batch_size, backend
):
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    store = LocalSnapshotStore(tmp_path)
    before = _capture(adapter, store, "baseline-v1", "a" * 32, batch_size, backend)
    after = _capture(adapter, store, version, "b" * 32, batch_size, backend)
    result = compare(before, after)
    assert result.columns["artifact_id"].tolist() == [0, 1, 2, 3, 4]
    assert result.columns["status"].tolist() == statuses
    assert result.overall is overall
    assert result.before.snapshot_id == "a" * 32
    assert result.after.snapshot_id == "b" * 32
    assert result.after.source_version == version
    assert result.after.capture_failures == (
        ("3:INJECTED_READ_FAILURE",) if version == "missing-v1" else ()
    )
    assert all(values.readonly for values in after.columns.values())
    saved = store.open("b" * 32)
    catalog = ArtifactCatalog(
        saved.metadata,
        {
            name: saved.arrays["c1_" + name]
            for name in ("artifact_id", "parent_id", "kind_id", "name_id")
        },
        (
            saved.arrays["names_payload"],
            saved.arrays["names_offsets"],
            saved.arrays["names_lengths"],
        ),
        discovery_complete=bool(saved.arrays["discovery_complete"][0]),
    )
    first = diff_query(result, catalog=catalog, limit=2)
    missing_detail = diff_query(result, catalog=catalog, resolution="record")
    assert missing_detail.availability is Availability.UNAVAILABLE
    assert missing_detail.reason is QueryReason.DETAIL_NOT_RETAINED
    assert missing_detail.requested_resolution == "record"
    assert missing_detail.resolution == missing_detail.before.resolution == "dataset"
    assert missing_detail.total_count is None and missing_detail.returned_count == 0
    assert missing_detail.next_cursor is None
    assert missing_detail.after.capture_failures == result.after.capture_failures
    exported = json.loads(json_result(first))
    assert exported["result"]["columns"]["artifact_id"] == ["0", "1"]
    assert exported["result"]["columns"]["status"] == list(map(int, statuses[:2]))
    assert exported["result"]["after"]["capture_failures"] == list(
        result.after.capture_failures
    )
    assert exported["result"]["truncated"] is True
    receipt = json.loads(json_receipt(saved.metadata))
    exported_csv = csv_result(first)
    csv_rows = list(csv.DictReader(StringIO(exported_csv.text, newline="")))
    assert [row["artifact_id"] for row in csv_rows] == ["0", "1"]
    assert [int(row["status"]) for row in csv_rows] == list(map(int, statuses[:2]))
    csv_metadata = json.loads(exported_csv.metadata)
    assert (
        csv_metadata["primary"]["sha256"]
        == sha256(exported_csv.text.encode("utf-8")).hexdigest()
    )
    assert csv_metadata["result"]["after"]["capture_failures"] == list(
        result.after.capture_failures
    )
    assert receipt["family"] == "scan"
    assert SnapshotMetadata.from_dict(receipt["result"]) == saved.metadata
    text = "".join(text_result(first).splitlines())
    assert "PIPEWHY DIFF" in text and "Returned 2; matching total 5" in text
    assert first.after.snapshot_id in text and first.query_id in text
    for failure in result.after.capture_failures:
        assert failure in text
    assert saved.metadata.snapshot_id in "".join(
        text_receipt(saved.metadata).splitlines()
    )
    tree = "".join(hierarchy_text(snapshot_query(catalog, limit=2)).splitlines())
    assert (
        "0 fixture [root; parent=18446744073709551615; kind=0; name_id=0; depth=0]"
        in tree
    )
    assert "1 A [child; parent=0; kind=1; name_id=1; depth=1]" in tree
    assert "Returned 2; matching total 5" in tree
    for failure in result.after.capture_failures:
        assert failure in tree
    resumed = diff_query(result, catalog=catalog, limit=2, cursor=first.next_cursor)
    assert first.scope_status is overall and first.after is result.after
    assert first.columns["artifact_id"].tolist() == [0, 1]
    assert first.columns["status"].tolist() == statuses[:2]
    assert resumed.columns["artifact_id"].tolist() == [2, 3]
    assert resumed.columns["status"].tolist() == statuses[2:4]
    assert first.total_count == first.scope_row_count == 5
    assert resumed.names.resolve(resumed.artifact_name_ids[0]) == "B"
    assert resumed.names.resolve(resumed.artifact_name_ids[1]) == "C"
    assert resumed.missing_name_count == 0
    assert resumed.after.capture_failures == result.after.capture_failures


@pytest.mark.parametrize(
    "version,status",
    [
        ("baseline-v1", CheckStatus.PASS),
        ("mutation-v1", CheckStatus.FAIL),
        ("missing-v1", CheckStatus.PASS),
    ],
)
def test_saved_native_observations_support_declared_copy_checks(
    tmp_path, version, status
):
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    declarations = adapter.lineage()
    evidence = json.loads(declarations.evidence)
    transforms = json.loads(declarations.transforms)
    # C4 has no server-issued declaration version; pin the actual captured control payload.
    identity = sha256(
        json.dumps(
            {
                "schema": "C1-1.0",
                "edges": {
                    name: list(map(str, values))
                    for name, values in declarations.edges.items()
                },
                "evidence": evidence,
                "transforms": transforms,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    graph = LineageGraph(
        LineageContext(
            declarations.namespace, "sha256:" + identity, "0", declarations.coverage
        ),
        adapter.discover().batches[0]["artifact_id"],
        declarations.edges,
        evidence_ids=array("Q", (entry["evidence_id"] for entry in evidence)),
        transform_ids=array("Q", (entry["transform_id"] for entry in transforms)),
    )
    store = LocalSnapshotStore(tmp_path)
    before = _capture(adapter, store, "baseline-v1", "a" * 32, 100, "cpu")
    data = _capture(adapter, store, version, "c" * 32, 100, "cpu")
    checks = []
    for edge_id, metadata in ((0, evidence[0]), (2, evidence[2])):
        assert metadata["kind"] == "declared-copy"
        selected = Evidence(
            metadata["evidence_id"],
            EvidenceKind.DECLARED,
            declarations.namespace,
            graph.context.source_version,
            True,
        )
        result = check_copy(graph, data, edge_id, evidence=selected)
        checks.append(result)
        assert result.status is status
        assert result.data.snapshot_id == "c" * 32
        assert result.data.source_version == version
        assert result.evidence is not None and not result.evidence.timing_known
        assert result.evidence.source_version != result.data.source_version
        assert result.evidence.kind is EvidenceKind.DECLARED
        assert bool(result.data.capture_failures) == (version == "missing-v1")
    divergence = divergence_candidates(LineageIndex(graph), before, data, checks=checks)
    assert divergence.candidates["artifact_id"].tolist() == (
        [2] if version == "mutation-v1" else []
    )
    if version == "mutation-v1":
        assert divergence.candidates["flags"].tolist() == [
            CandidateFlags.INCOMING_FAILED | CandidateFlags.OUTGOING_FAILED
        ]
        assert divergence.supports["endpoint"].tolist() == [
            Endpoint.TARGET,
            Endpoint.SOURCE,
        ]
        assert divergence.candidates["incoming_failed_count"].tolist() == [1]
        assert divergence.candidates["outgoing_failed_count"].tolist() == [1]
    assert divergence.comparison.after.capture_failures == data.context.capture_failures
    ranking = rank_earliest(divergence)
    assert ranking.status is (
        RankingStatus.UNKNOWN if version == "mutation-v1" else RankingStatus.EMPTY
    )
    assert ranking.earliest_candidate_indices.tolist() == (
        [0] if version == "mutation-v1" else []
    )
    candidate_impact = impact(
        LineageIndex(graph), divergence.candidates["artifact_id"], divergence=divergence
    )
    assert candidate_impact.columns["artifact_id"].tolist() == (
        [3, 4] if version == "mutation-v1" else []
    )
    assert candidate_impact.observed_changed_count == 0
    upstream_impact = impact(LineageIndex(graph), [1], divergence=divergence)
    assert upstream_impact.columns["artifact_id"].tolist() == [2, 3, 4]
    assert upstream_impact.potential_count == 3
    assert upstream_impact.observed_changed_count == int(version == "mutation-v1")
    first_impact = impact_query(upstream_impact, limit=2)
    last_impact = impact_query(
        upstream_impact, limit=2, cursor=first_impact.next_cursor
    )
    assert first_impact.columns["artifact_id"].tolist() == [2, 3]
    assert last_impact.columns["artifact_id"].tolist() == [4]
    assert first_impact.scope_potential_count == 3
    assert first_impact.scope_observed_changed_count == int(version == "mutation-v1")
    assert first_impact.after is data.context
    assert first_impact.after.capture_failures == data.context.capture_failures
    assert first_impact.observed_availability is Availability.AVAILABLE
    incident_input = incident_observations(
        ranking, IncidentPolicy(10, "fixture-observation-clock")
    )
    assert incident_input.columns["candidate_index"].tolist() == (
        [0] if version == "mutation-v1" else []
    )
    assert incident_input.columns["mergeable"].tolist() == (
        [0] if version == "mutation-v1" else []
    )
    if version == "mutation-v1":
        identity = incident_input.resolve_key(
            incident_input.columns["observation_key_id"][0]
        )
        assert json.loads(identity)[2:4] == ["a" * 32, "c" * 32]
    initial_registry = IncidentRegistry("d" * 32, incident_input.policy)
    registered = initial_registry.register(incident_input)
    repeated = registered.registry.register(incident_input)
    count = int(version == "mutation-v1")
    assert initial_registry.observation_count == 0
    assert (
        registered.registry.observation_count
        == repeated.registry.observation_count
        == count
    )
    assert registered.registry.episode_count == repeated.registry.episode_count == count
    assert repeated.registry.episodes["occurrence_count"].tolist() == (
        [1] if count else []
    )
    assert repeated.columns["flags"].tolist() == (
        [IncidentFlags.REPEATED | IncidentFlags.TIME_UNKNOWN] if count else []
    )
    registry_store = LocalSnapshotStore(tmp_path / "incident-registry")
    registry_metadata = SnapshotMetadata(
        "e" * 32,
        graph.context.source_namespace,
        "incident-registry-v1",
        "immutable-derived-registry",
        graph.context.scope,
        1,
        2,
        data.context.fingerprint,
        "dataset",
        "COMPLETE",
        count,
        count,
    )
    registry_store.publish(registry_metadata, repeated.registry.export_arrays())
    reopened_registry = IncidentRegistry.from_arrays(
        registry_store.open("e" * 32).arrays
    )
    restored_repeat = reopened_registry.register(incident_input)
    episodes = incident_query(reopened_registry, limit=1, event_limit=1)
    observations_page = incident_query(
        restored_repeat.registry, view=IncidentView.OBSERVATIONS, limit=1
    )
    assert episodes.registry_id == "d" * 32
    assert episodes.total_count == observations_page.total_count == count
    assert episodes.columns["occurrence_count"].tolist() == ([1] if count else [])
    assert observations_page.columns["observation_index"].tolist() == (
        [0] if count else []
    )
    assert episodes.next_cursor is observations_page.next_cursor is None
    assert episodes.analysis_availability is Availability.UNAVAILABLE
    explained = incident_query(reopened_registry, sources=(incident_input,))
    integrity = integrity_query(
        divergence.comparison,
        registry=reopened_registry,
        impact_result=upstream_impact,
    )
    totals = dict(
        zip(integrity.columns["metric_id"], integrity.columns["value"], strict=True)
    )
    assert sum(totals[i] for i in range(6)) == 5
    assert integrity.comparison_scope_row_count == 5
    assert totals[IntegrityMetric.INCIDENT_EPISODES] == count
    assert totals[IntegrityMetric.INCIDENT_OBSERVATIONS] == count
    assert totals[IntegrityMetric.POTENTIAL_IMPACT] == 3
    assert totals[IntegrityMetric.OBSERVED_IMPACT] == count
    assert totals[IntegrityMetric.CONTENT_COMPARABLE] == (
        3 if version == "missing-v1" else 4
    )
    assert totals[IntegrityMetric.CONTENT_UNTESTED] == (
        2 if version == "missing-v1" else 1
    )
    assert integrity.after.capture_failures == data.context.capture_failures
    assert explained.analysis_availability is Availability.AVAILABLE
    exported_explanation = json.loads(json_result(explained))["result"]
    assert exported_explanation["analysis_availability"] == "AVAILABLE"
    assert len(exported_explanation["analysis"]["items"]) == count
    assert len(explained.analysis.items) == count
    if count:
        explanation = explained.analysis.items[0]
        assert explanation.before.snapshot_id == "a" * 32
        assert explanation.after.snapshot_id == "c" * 32
        assert explanation.after.capture_failures == data.context.capture_failures
        assert explanation.candidate["artifact_id"].tolist() == [2]
        assert explanation.timing["time_valid"].tolist() == [0]
        assert explanation.clock_domain is None
        assert explanation.ranking_status is RankingStatus.UNKNOWN
        assert [check.edge_id for check in explanation.checks] == [0, 2]
        assert all(check.status is CheckStatus.FAIL for check in explanation.checks)
    if count:
        assert episodes.columns["anchor_valid"].tolist() == [0]
        assert observations_page.columns["flags"].tolist() == [
            IncidentFlags.NEW_EPISODE | IncidentFlags.TIME_UNKNOWN
        ]
        assert (
            observations_page.keys.resolve(
                observations_page.columns["observation_key_id"][0]
            )
            == identity
        )
    assert reopened_registry.registry_id == "d" * 32
    assert restored_repeat.registry.observation_count == count
    assert restored_repeat.registry.episodes["occurrence_count"].tolist() == (
        [1] if count else []
    )
    assert (
        restored_repeat.columns["incident_id"].tolist()
        == repeated.columns["incident_id"].tolist()
    )
    saved = store.open("c" * 32)
    names = ArtifactCatalog(
        saved.metadata,
        {
            name: saved.arrays["c1_" + name]
            for name in ("artifact_id", "parent_id", "kind_id", "name_id")
        },
        (
            saved.arrays["names_payload"],
            saved.arrays["names_offsets"],
            saved.arrays["names_lengths"],
        ),
        discovery_complete=bool(saved.arrays["discovery_complete"][0]),
    )
    captured_evidence = tuple(
        Evidence(
            entry["evidence_id"],
            EvidenceKind.DECLARED,
            declarations.namespace,
            graph.context.source_version,
            True,
        )
        for entry in evidence
    )
    first_graph = lineage_query(
        LineageIndex(graph),
        ArtifactSelector(artifact_id=1),
        depth=None,
        catalog=names,
        evidence=captured_evidence,
        limit=2,
    )
    last_graph = lineage_query(
        LineageIndex(graph),
        ArtifactSelector(artifact_id=1),
        depth=None,
        catalog=names,
        evidence=captured_evidence,
        limit=2,
        cursor=first_graph.next_cursor,
    )
    assert first_graph.columns["edge_id"].tolist() == [0, 1]
    assert last_graph.columns["edge_id"].tolist() == [2]
    assert first_graph.total_count == 3 and first_graph.total_node_count == 4
    assert first_graph.node_ids.tolist() == [1, 2, 3]
    graph_view = "".join(graph_text(first_graph).splitlines())
    assert 'edge 0: 1 "A" → 2 "B" [COPY (0)' in graph_view
    assert 'edge 1: 2 "B" → 3 "C" [TRANSFORM (1)' in graph_view
    assert "edge 2:" not in graph_view
    assert "Returned 2; matching total 3; start 0; more True" in graph_view
    assert first_graph.graph.source_version in graph_view
    assert last_graph.node_ids.tolist() == [1, 2, 4]
    assert [item.evidence_id for item in first_graph.evidence] == [0, 1]
    assert all(
        item.kind is EvidenceKind.DECLARED and not item.timing_known
        for item in first_graph.evidence
    )
    assert first_graph.names_source is saved.metadata
    assert first_graph.names_source.failures == data.context.capture_failures
    assert [first_graph.names.resolve(name) for name in first_graph.node_name_ids] == [
        "A",
        "B",
        "C",
    ]
