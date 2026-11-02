from array import array
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.compare import ArtifactObservations, ComparisonContext, Reason, Status
from pipewhy.compare.observations import BYTE_COLUMNS, ROW_COLUMNS
from pipewhy.fingerprint.cpu import fingerprint_batches
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.lineage import (
    CheckStatus,
    Evidence,
    EvidenceKind,
    LineageContext,
    LineageGraph,
    RetainedReason,
    RetainedRecords,
    RowReason,
    TransformRule,
    check_transform,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from tests.helpers.local_records import captured_record_batches


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize(
    "version,status",
    [
        ("baseline-v1", CheckStatus.PASS),
        ("mutation-v1", CheckStatus.FAIL),
        ("missing-v1", CheckStatus.UNKNOWN),
    ],
)
def test_saved_fixture_rows_verify_declared_transform_without_hash_equality_or_live_fallback(
    tmp_path, profile, version, status
):
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    lineage, discovery = adapter.lineage(), adapter.discover()
    document = {
        "schema_version": "1.0",
        "source_namespace": lineage.namespace,
        "scope": "0",
        "coverage": lineage.coverage,
        "artifact_ids": list(map(str, discovery.batches[0]["artifact_id"])),
        "edges": {
            name: list(map(str, values)) for name, values in lineage.edges.items()
        },
        "evidence": json.loads(lineage.evidence),
        "transforms": json.loads(lineage.transforms),
    }
    declaration_bytes = json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode()
    context = FingerprintContext(
        sha256(
            b"C4: field 0 uint64 key; field 1 B int cents / C Decimal dollars"
        ).hexdigest(),
        profile.identity,
    )
    columns = {
        name: array("B" if name in BYTE_COLUMNS else "Q") for name in ROW_COLUMNS
    }
    columns["fingerprint_words"] = array("Q")
    arrays = {"declarations": declaration_bytes}
    expected = returned = 0
    failures = []
    for artifact in (2, 3):
        read = adapter.read(artifact, version, profile=profile, batch_size=100)
        assert read.expected_records is not None
        expected += read.expected_records
        returned += read.returned_records
        available = read.status == "COMPLETE"
        batches = tuple(captured_record_batches(read))
        if available:
            assert len(batches) == 1
            payload = fingerprint_batches(iter(batches), context, partitions=2).words
            batch = batches[0]
        else:
            failures.append(f"{artifact}:{read.reason}")
            payload = array("Q")
            batch = RecordBatch(profile.identity, array("Q"), array("Q"), array("Q"))
        arrays.update(
            {
                f"data_{artifact}_words": batch.words,
                f"data_{artifact}_offsets": batch.offsets,
                f"data_{artifact}_lengths": batch.lengths,
            }
        )
        row = (
            artifact,
            0,
            1,
            100 + artifact,
            2,
            1 if available else 2,
            int(available),
            len(columns["fingerprint_words"]),
            len(payload),
        )
        for name, value in zip(ROW_COLUMNS, row, strict=True):
            columns[name].append(value)
        columns["fingerprint_words"].extend(payload)
    metadata = SnapshotMetadata(
        "e" * 32,
        lineage.namespace,
        version,
        adapter.capabilities().consistency,
        "artifacts:2,3",
        1,
        2,
        context,
        "value",
        "PARTIAL" if failures else "COMPLETE",
        expected,
        returned,
        tuple(failures),
    )
    arrays.update({f"observation_{name}": values for name, values in columns.items()})
    store = LocalSnapshotStore(tmp_path)
    store.publish(metadata, arrays)
    snapshot = store.open(metadata.snapshot_id)
    saved_document = json.loads(snapshot.arrays["declarations"].tobytes())
    declaration_version = (
        "sha256:" + sha256(snapshot.arrays["declarations"].tobytes()).hexdigest()
    )
    selected = [
        row
        for row, (source, target) in enumerate(
            zip(
                saved_document["edges"]["source_id"],
                saved_document["edges"]["target_id"],
            )
        )
        if int(source) in (2, 3) and int(target) in (2, 3)
    ]
    graph = LineageGraph(
        LineageContext(
            saved_document["source_namespace"],
            declaration_version,
            metadata.scope,
            saved_document["coverage"],
            snapshot_id=metadata.snapshot_id,
        ),
        snapshot.arrays["observation_artifact_id"],
        {
            name: array(
                "B" if name == "relation_id" else "Q",
                (int(values[row]) for row in selected),
            )
            for name, values in saved_document["edges"].items()
        },
        evidence_ids=array(
            "Q", (entry["evidence_id"] for entry in saved_document["evidence"])
        ),
        transform_ids=array(
            "Q", (entry["transform_id"] for entry in saved_document["transforms"])
        ),
    )
    data_context = replace(
        ComparisonContext.from_metadata(snapshot.metadata, discovery_complete=True),
        resolution="dataset",
    )
    data = ArtifactObservations(
        data_context, {name: snapshot.arrays[f"observation_{name}"] for name in columns}
    )
    details = [
        RetainedRecords(
            snapshot.metadata,
            artifact,
            100 + artifact,
            RecordBatch(
                profile.identity,
                snapshot.arrays[f"data_{artifact}_words"],
                snapshot.arrays[f"data_{artifact}_offsets"],
                snapshot.arrays[f"data_{artifact}_lengths"],
            ),
        )
        for artifact in (2, 3)
    ]
    declaration = saved_document["transforms"][0]
    rule = TransformRule(
        declaration["transform_id"],
        declaration_version,
        declaration["name"],
        declaration["key_field_id"],
        declaration["amount_field_id"],
        declaration["integer_factor"],
        declaration["source_unit"],
        declaration["target_unit"],
    )
    evidence_metadata = saved_document["evidence"][1]
    assert evidence_metadata["kind"] == "declared-transform"
    evidence = Evidence(
        evidence_metadata["evidence_id"],
        EvidenceKind.DECLARED,
        saved_document["source_namespace"],
        declaration_version,
        True,
    )
    result = check_transform(
        graph,
        data,
        1,
        rule=rule,
        source=details[0],
        target=details[1],
        evidence=evidence,
    )
    assert result.check.status is status
    assert result.check.data.source_version == version
    assert result.check.evidence is not None and not result.check.evidence.timing_known
    if version == "baseline-v1":
        assert result.check.content_status is Status.CHANGED
        assert result.rows["status"].tolist() == [CheckStatus.PASS] * 2
    elif version == "mutation-v1":
        assert result.rows["status"].tolist() == [CheckStatus.PASS, CheckStatus.FAIL]
        assert result.rows["reason"].tolist() == [RowReason.MATCH, RowReason.DIFFERENT]
    else:
        assert result.check.content_reason is Reason.READ_ERROR
        assert (
            result.target is not None
            and result.target.reason is RetainedReason.READ_ERROR
        )
        assert result.check.data.capture_failures == ("3:INJECTED_READ_FAILURE",)
        assert result.rows["status"].tolist() == []
