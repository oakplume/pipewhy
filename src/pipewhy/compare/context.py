from dataclasses import dataclass
from enum import IntEnum
from types import MappingProxyType

from pipewhy.fingerprint.records import ALGORITHM_ID, FingerprintContext
from pipewhy.model.identities import require_sha256
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import SnapshotMetadata, snapshot_id

RESOLUTIONS = MappingProxyType({"dataset": 1, "record": 2, "value": 3})
SUPPORTED_PROFILES = frozenset(profile.identity for profile in Profile)


class Reason(IntEnum):
    NONE = 0
    VALUE_CHANGED = 1
    PRESENCE_ADDED = 2
    PRESENCE_REMOVED = 3
    DISCOVERY_INCOMPLETE = 4
    NOT_CAPTURED = 5
    READ_ERROR = 6
    PARTIAL_READ = 7
    NAMESPACE_MISMATCH = 8
    SCOPE_MISMATCH = 9
    ALGORITHM_UNSUPPORTED = 10
    PROFILE_MISMATCH = 11
    SCHEMA_MISMATCH = 12
    MODE_MISMATCH = 13
    ORDERED_OFFSET_MISMATCH = 14
    PARENT_CHANGED = 15
    LEVEL_CHANGED = 16
    CHILD_CHANGED = 17
    CHILD_UNKNOWN = 18
    CHILD_INCOMPARABLE = 19
    RESOLUTION_UNAVAILABLE = 20
    CONTAINER_SAME = 21
    SELECTION_UNAVAILABLE = 22
    PROFILE_UNSUPPORTED = 23
    CAPTURE_INCOMPLETE = 24


@dataclass(frozen=True)
class ComparisonContext:
    snapshot_id: str
    source_namespace: str
    source_version: str
    scope: str
    fingerprint: FingerprintContext
    resolution: str
    discovery_complete: bool
    algorithm_id: str = ALGORITHM_ID
    capture_failures: tuple[str, ...] = ()

    def __post_init__(self):
        snapshot_id(self.snapshot_id)
        for value in (self.source_namespace, self.source_version, self.scope):
            if type(value) is not str or not value:
                raise ValueError(
                    "Comparison source/version/scope must be nonempty strings"
                )
            value.encode("utf-8")
        if type(self.fingerprint) is not FingerprintContext:
            raise ValueError("Comparison requires a fingerprint context")
        if type(self.resolution) is not str or self.resolution not in RESOLUTIONS:
            raise ValueError("Unsupported comparison resolution")
        if type(self.discovery_complete) is not bool:
            raise ValueError("Discovery completeness must be an explicit boolean")
        require_sha256(self.algorithm_id, "Algorithm identity")
        if type(self.capture_failures) is not tuple:
            raise ValueError("Comparison capture failures must be an immutable tuple")
        for reason in self.capture_failures:
            if type(reason) is not str or not reason:
                raise ValueError(
                    "Comparison capture failures must contain nonempty strings"
                )
            reason.encode("utf-8")

    @classmethod
    def from_metadata(
        cls, metadata: SnapshotMetadata, *, discovery_complete: bool
    ) -> ComparisonContext:
        return cls(
            metadata.snapshot_id,
            metadata.source_namespace,
            metadata.source_version,
            metadata.scope,
            metadata.context,
            metadata.resolution,
            discovery_complete,
            capture_failures=metadata.failures,
        )


def eligibility(
    before: ComparisonContext, after: ComparisonContext, *, resolution: str = "dataset"
) -> Reason:
    if type(resolution) is not str or resolution not in RESOLUTIONS:
        raise ValueError("Unsupported requested comparison resolution")
    if before.source_namespace != after.source_namespace:
        return Reason.NAMESPACE_MISMATCH
    if before.scope != after.scope:
        return Reason.SCOPE_MISMATCH
    if before.algorithm_id != ALGORITHM_ID or after.algorithm_id != ALGORITHM_ID:
        return Reason.ALGORITHM_UNSUPPORTED
    if (
        before.fingerprint.profile_id not in SUPPORTED_PROFILES
        or after.fingerprint.profile_id not in SUPPORTED_PROFILES
    ):
        return Reason.PROFILE_UNSUPPORTED
    if before.fingerprint.profile_id != after.fingerprint.profile_id:
        return Reason.PROFILE_MISMATCH
    if before.fingerprint.schema_id != after.fingerprint.schema_id:
        return Reason.SCHEMA_MISMATCH
    if before.fingerprint.mode != after.fingerprint.mode:
        return Reason.MODE_MISMATCH
    if RESOLUTIONS[resolution] > min(
        RESOLUTIONS[before.resolution], RESOLUTIONS[after.resolution]
    ):
        return Reason.RESOLUTION_UNAVAILABLE
    return Reason.NONE
