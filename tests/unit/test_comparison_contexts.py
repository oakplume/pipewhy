from dataclasses import FrozenInstanceError, replace
from hashlib import sha256

import pytest

from pipewhy.compare.context import ComparisonContext, Reason, eligibility
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import SnapshotMetadata

FINGERPRINT = FingerprintContext(sha256(b"field 0 uint64").hexdigest())
BASE = ComparisonContext(
    "a" * 32, "fixture", "baseline-v1", "all", FINGERPRINT, "record", True
)


def test_metadata_handoff_preserves_context_without_inferring_discovery_from_reads():
    metadata = SnapshotMetadata(
        "a" * 32,
        "fixture",
        "baseline-v1",
        "immutable",
        "all",
        1,
        2,
        FINGERPRINT,
        "record",
        "PARTIAL",
        2,
        1,
        ("READ_FAILED",),
    )
    context = ComparisonContext.from_metadata(metadata, discovery_complete=True)
    assert context == replace(BASE, capture_failures=("READ_FAILED",))
    assert context.discovery_complete
    assert (
        ComparisonContext.from_metadata(
            metadata, discovery_complete=False
        ).discovery_complete
        is False
    )


def test_history_versions_and_different_retained_detail_do_not_preclude_dataset_comparison():
    after = replace(
        BASE, snapshot_id="b" * 32, source_version="mutation-v1", resolution="value"
    )
    assert eligibility(BASE, after) is Reason.NONE
    assert eligibility(BASE, after, resolution="record") is Reason.NONE
    assert eligibility(BASE, after, resolution="value") is Reason.RESOLUTION_UNAVAILABLE
    assert (
        eligibility(replace(BASE, resolution="dataset"), after, resolution="record")
        is Reason.RESOLUTION_UNAVAILABLE
    )
    with pytest.raises(FrozenInstanceError):
        setattr(BASE, "scope", "other")


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"source_namespace": "other"}, Reason.NAMESPACE_MISMATCH),
        ({"scope": "other"}, Reason.SCOPE_MISMATCH),
        ({"algorithm_id": "0" * 64}, Reason.ALGORITHM_UNSUPPORTED),
        (
            {
                "fingerprint": FingerprintContext(
                    FINGERPRINT.schema_id, Profile.LOGICAL.identity
                )
            },
            Reason.PROFILE_MISMATCH,
        ),
        ({"fingerprint": FingerprintContext("0" * 64)}, Reason.SCHEMA_MISMATCH),
        (
            {
                "fingerprint": FingerprintContext(
                    FINGERPRINT.schema_id, mode=Mode.ORDERED
                )
            },
            Reason.MODE_MISMATCH,
        ),
    ],
)
def test_incompatible_context_pairs_report_specific_reasons(changes, reason):
    other = replace(BASE, **changes)
    assert eligibility(BASE, other) is reason
    assert eligibility(other, BASE) is reason


def test_matching_unknown_algorithms_do_not_gain_eligibility():
    future = replace(BASE, algorithm_id="0" * 64)
    assert eligibility(future, future) is Reason.ALGORITHM_UNSUPPORTED


def test_matching_unknown_profiles_do_not_gain_eligibility():
    future = replace(
        BASE, fingerprint=FingerprintContext(FINGERPRINT.schema_id, "0" * 64)
    )
    assert eligibility(future, future) is Reason.PROFILE_UNSUPPORTED


@pytest.mark.parametrize(
    "changes,message",
    [
        ({"snapshot_id": "../escape"}, "Snapshot ID"),
        ({"source_namespace": ""}, "nonempty strings"),
        ({"source_version": None}, "nonempty strings"),
        ({"scope": ""}, "nonempty strings"),
        ({"fingerprint": None}, "fingerprint context"),
        ({"resolution": "future"}, "resolution"),
        ({"resolution": None}, "resolution"),
        ({"discovery_complete": 1}, "explicit boolean"),
        ({"algorithm_id": "truncated"}, "full lowercase SHA-256"),
        ({"capture_failures": []}, "immutable tuple"),
        ({"capture_failures": ("",)}, "nonempty strings"),
    ],
)
def test_malformed_contexts_fail_before_comparison(changes, message):
    with pytest.raises(ValueError, match=message):
        replace(BASE, **changes)


def test_unknown_resolution_and_invalid_unicode_are_not_silently_normalized():
    with pytest.raises(ValueError, match="requested comparison resolution"):
        eligibility(BASE, BASE, resolution="future")
    with pytest.raises(UnicodeEncodeError):
        replace(BASE, scope="\ud800")
