from array import array
from collections.abc import Mapping
from enum import IntEnum, IntFlag
from types import MappingProxyType
from typing import NamedTuple

from pipewhy.compare.context import ComparisonContext, Reason

RESULT_SCHEMA_VERSION = "1.0"
RESULT_COLUMNS = (
    "artifact_id",
    "parent_id",
    "before_parent_id",
    "after_parent_id",
    "before_index",
    "after_index",
    "before_observation_id",
    "after_observation_id",
    "before_observed_at_ns",
    "after_observed_at_ns",
    "level",
    "status",
    "reason",
    "flags",
)
BYTE_COLUMNS = ("level", "status", "reason")


class Status(IntEnum):
    SAME = 0
    CHANGED = 1
    ADDED = 2
    REMOVED = 3
    UNKNOWN = 4
    INCOMPARABLE = 5


class Flags(IntFlag):
    BEFORE_PRESENT = 1 << 0
    AFTER_PRESENT = 1 << 1
    BEFORE_DISCOVERY_COMPLETE = 1 << 2
    AFTER_DISCOVERY_COMPLETE = 1 << 3
    BEFORE_CAPTURED = 1 << 4
    AFTER_CAPTURED = 1 << 5
    BEFORE_READ_COMPLETE = 1 << 6
    AFTER_READ_COMPLETE = 1 << 7
    PARENT_CHANGED = 1 << 8
    LEVEL_CHANGED = 1 << 9
    SUBTREE_UNKNOWN = 1 << 10
    SUBTREE_INCOMPARABLE = 1 << 11
    SUBTREE_CHANGED = 1 << 12
    BEFORE_PARENT_OUTSIDE_SCOPE = 1 << 13
    AFTER_PARENT_OUTSIDE_SCOPE = 1 << 14


class ComparisonResult(NamedTuple):
    before: ComparisonContext
    after: ComparisonContext
    overall: Status
    reason: Reason
    columns: Mapping[str, memoryview]
    resolution: str = "dataset"

    @property
    def schema_version(self) -> str:
        return RESULT_SCHEMA_VERSION


def empty_columns() -> dict[str, array[int]]:
    return {
        name: array("B" if name in BYTE_COLUMNS else "Q") for name in RESULT_COLUMNS
    }


def freeze_columns(columns: Mapping[str, array[int]]) -> Mapping[str, memoryview]:
    if any(values.typecode not in ("B", "Q") for values in columns.values()):
        raise TypeError("Owned result columns require uint8 or uint64 arrays")
    return MappingProxyType(
        {
            name: memoryview(values.tobytes()).cast(
                "B" if values.typecode == "B" else "Q"
            )
            for name, values in columns.items()
        }
    )


def summarize(
    columns: Mapping[str, array[int]],
    before: ComparisonContext,
    after: ComparisonContext,
) -> tuple[Status, Reason]:
    statuses = columns["status"]
    if any(
        status in (Status.CHANGED, Status.ADDED, Status.REMOVED) for status in statuses
    ):
        return Status.CHANGED, Reason.CHILD_CHANGED
    if Status.INCOMPARABLE in statuses:
        return Status.INCOMPARABLE, Reason.CHILD_INCOMPARABLE
    if not before.discovery_complete or not after.discovery_complete:
        return Status.UNKNOWN, Reason.DISCOVERY_INCOMPLETE
    if before.capture_failures or after.capture_failures:
        return Status.UNKNOWN, Reason.CAPTURE_INCOMPLETE
    if Status.UNKNOWN in statuses:
        return Status.UNKNOWN, Reason.CHILD_UNKNOWN
    return Status.SAME, Reason.NONE
