from array import array
from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.compare import ArtifactObservations, ComparisonContext
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.lineage import (
    CheckStatus,
    RetainedReason,
    RetainedRecords,
    check_retained_records,
)
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata


@pytest.mark.parametrize("mode", list(Mode))
def test_reopened_value_payloads_bind_to_their_actual_saved_observation(tmp_path, mode):
    context = FingerprintContext(
        sha256(b"field 0 row key; field 1 integer cents").hexdigest(), mode=mode
    )
    records = [
        encode_record([(0, index), (1, amount)])
        for index, amount in enumerate((100, 250))
    ]
    pool, offsets, lengths = array("Q"), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    state = fingerprint(records, context, start=7 if mode is Mode.ORDERED else 0)
    columns = {
        "artifact_id": array("Q", [1]),
        "parent_id": array("Q", [NULL_ID]),
        "level": array("B", [1]),
        "observation_id": array("Q", [7]),
        "observed_at_ns": array("Q", [2]),
        "observation_status": array("B", [1]),
        "read_complete": array("B", [1]),
        "fingerprint_offset": array("Q", [0]),
        "fingerprint_length": array("Q", [8]),
        "fingerprint_words": state.words,
    }
    metadata = SnapshotMetadata(
        "d" * 32,
        "fixture-values",
        "baseline-v1",
        "captured-fixture",
        "artifact:1",
        1,
        2,
        context,
        "value",
        "COMPLETE",
        2,
        2,
    )
    store = LocalSnapshotStore(tmp_path)
    store.publish(
        metadata,
        {
            "record_words": pool,
            "record_offsets": offsets,
            "record_lengths": lengths,
            **{f"observation_{name}": values for name, values in columns.items()},
        },
    )
    reopened = store.open(metadata.snapshot_id)
    # The generic node view exposes dataset nodes; retained C2 payloads serve this separate check.
    comparison_context = replace(
        ComparisonContext.from_metadata(reopened.metadata, discovery_complete=True),
        resolution="dataset",
    )
    observations = ArtifactObservations(
        comparison_context,
        {name: reopened.arrays[f"observation_{name}"] for name in columns},
    )
    batch = RecordBatch(
        context.profile_id,
        reopened.arrays["record_words"],
        reopened.arrays["record_offsets"],
        reopened.arrays["record_lengths"],
    )
    details = RetainedRecords(reopened.metadata, 1, 7, batch)
    result = check_retained_records(details, observations, 1)
    assert result.status is CheckStatus.PASS and result.reason is RetainedReason.MATCH
    assert (
        result.metadata is reopened.metadata and result.metadata.resolution == "value"
    )
    assert result.context.resolution == "dataset"
    assert result.records is not None and result.records[0].tobytes() == pool.tobytes()
    assert all(view.readonly for view in result.records)
    changed = array("Q", reopened.arrays["record_words"])
    changed[-1] += 1
    mismatched = check_retained_records(
        replace(details, records=batch._replace(words=changed)), observations, 1
    )
    assert mismatched.status is CheckStatus.INCOMPARABLE
    assert mismatched.reason is RetainedReason.FINGERPRINT_MISMATCH
    assert mismatched.records is None
