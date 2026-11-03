"""Shared C4 discovery and lineage responses over owned flat buffers."""

from array import array
from typing import NamedTuple

Columns = dict[str, array[int]]
UNKNOWN_LINEAGE_FAILURE = "UPSTREAM_LINEAGE_NOT_PROVIDED"


class Discovery(NamedTuple):
    namespace: str
    scope: int
    batches: tuple[Columns, ...]
    labels: tuple[memoryview, memoryview, memoryview]
    coverage: str


class LineageResult(NamedTuple):
    namespace: str
    edges: Columns
    evidence: bytes
    transforms: bytes
    coverage: str
    failures: tuple[str, ...] = ()
