"""Bind supplied historical C2 rows to their capture metadata and observed C3 state."""

from array import array
from dataclasses import dataclass
from enum import StrEnum
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, Reason, eligibility
from pipewhy.compare.observations import ArtifactObservations
from pipewhy.fingerprint.records import Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.lineage.checks import CheckStatus
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import (
    RecordBatch,
    batch_views,
    uint64_words,
    validate_batch_limits,
)
from pipewhy.normalize.records import EncodedRecord
from pipewhy.snapshots.manifest import SnapshotMetadata


@dataclass(frozen=True)
class RetainedRecords:
    """Borrow snapshot payloads; keep aliases stable throughout validation and use."""

    metadata: SnapshotMetadata
    artifact_id: int
    observation_id: int
    records: RecordBatch

    def __post_init__(self):
        if (
            type(self.metadata) is not SnapshotMetadata
            or type(self.records) is not RecordBatch
        ):
            raise TypeError(
                "Retained records require snapshot metadata and a C2 RecordBatch"
            )
        require_id(self.artifact_id, "Retained artifact")
        require_id(self.observation_id, "Retained observation")
        if self.records.profile_id != self.metadata.context.profile_id:
            raise ValueError("Retained batch and snapshot profiles are incompatible")


class RetainedReason(StrEnum):
    MATCH = "MATCH"
    UNAVAILABLE = "UNAVAILABLE"
    CONTEXT_MISMATCH = "CONTEXT_MISMATCH"
    UNSUPPORTED_POLICY = "UNSUPPORTED_POLICY"
    OBSERVATION_UNAVAILABLE = "OBSERVATION_UNAVAILABLE"
    READ_ERROR = "READ_ERROR"
    PARTIAL_READ = "PARTIAL_READ"
    FINGERPRINT_MISMATCH = "FINGERPRINT_MISMATCH"


class RetainedCheck(NamedTuple):
    context: ComparisonContext
    artifact_id: int
    observation_id: int
    metadata: SnapshotMetadata | None
    status: CheckStatus
    reason: RetainedReason
    records: tuple[memoryview, memoryview, memoryview] | None


def check_retained_records(
    details: RetainedRecords | None,
    observations: ArtifactObservations,
    artifact_id: int,
    *,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> RetainedCheck:
    if type(observations) is not ArtifactObservations:
        raise TypeError("Retained checks require validated ArtifactObservations")
    if details is not None and type(details) is not RetainedRecords:
        raise TypeError("Retained checks require RetainedRecords or None")
    require_id(artifact_id, "Retained selection")
    validate_batch_limits(record_limit, word_limit)
    row = observations._position(artifact_id)
    observation_id = (
        observations.columns["observation_id"][row] if row != NULL_ID else NULL_ID
    )
    context = observations.context

    def result(status, reason, records=None):
        return RetainedCheck(
            context,
            artifact_id,
            observation_id,
            details.metadata if details is not None else None,
            status,
            reason,
            records,
        )

    if details is None:
        return result(CheckStatus.UNKNOWN, RetainedReason.UNAVAILABLE)
    if eligibility(context, context) is not Reason.NONE:
        return result(CheckStatus.INCOMPARABLE, RetainedReason.UNSUPPORTED_POLICY)
    metadata = details.metadata
    captured_context = (
        metadata.snapshot_id,
        metadata.source_namespace,
        metadata.source_version,
        metadata.scope,
        metadata.context,
    )
    requested_context = (
        context.snapshot_id,
        context.source_namespace,
        context.source_version,
        context.scope,
        context.fingerprint,
    )
    if details.artifact_id != artifact_id or captured_context != requested_context:
        return result(CheckStatus.INCOMPARABLE, RetainedReason.CONTEXT_MISMATCH)
    if row == NULL_ID or observations.columns["observation_status"][row] == 0:
        return result(CheckStatus.UNKNOWN, RetainedReason.OBSERVATION_UNAVAILABLE)
    if observations.columns["observation_status"][row] == 2:
        return result(CheckStatus.UNKNOWN, RetainedReason.READ_ERROR)
    if details.observation_id != observation_id:
        return result(CheckStatus.INCOMPARABLE, RetainedReason.CONTEXT_MISMATCH)
    if metadata.resolution != "value":
        return result(CheckStatus.UNKNOWN, RetainedReason.UNAVAILABLE)
    if not observations.columns["read_complete"][row]:
        return result(CheckStatus.UNKNOWN, RetainedReason.PARTIAL_READ)
    pool, offsets, lengths = (
        uint64_words(details.records.words),
        uint64_words(details.records.offsets),
        uint64_words(details.records.lengths),
    )
    if (
        len(pool) > word_limit
        or len(offsets) > record_limit
        or len(lengths) > record_limit
    ):
        raise ValueError("Retained records exceed configured batch limits")
    pool, offsets, lengths = batch_views(pool, offsets, lengths)
    expected = observations._state(row)
    if len(offsets) != expected.count:
        return result(CheckStatus.INCOMPARABLE, RetainedReason.FINGERPRINT_MISMATCH)
    actual = fingerprint(
        (
            EncodedRecord(
                details.records.profile_id, array("Q", pool[offset : offset + length])
            )
            for offset, length in zip(offsets, lengths, strict=True)
        ),
        context.fingerprint,
        start=expected.start if context.fingerprint.mode is Mode.ORDERED else 0,
    )
    if actual != expected:
        return result(CheckStatus.INCOMPARABLE, RetainedReason.FINGERPRINT_MISMATCH)
    return result(
        CheckStatus.PASS,
        RetainedReason.MATCH,
        tuple(view.toreadonly() for view in (pool, offsets, lengths)),
    )
