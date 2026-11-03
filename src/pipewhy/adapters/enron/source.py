"""Stable dataset discovery and honest lineage capabilities for pinned Enron data."""

from array import array
from collections.abc import Generator
from dataclasses import dataclass
from itertools import batched

from pipewhy.adapters.contracts import Discovery, LineageResult, UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.enron.cache import PinnedSource
from pipewhy.adapters.enron.reader import iter_record_batches
from pipewhy.model.identities import require_id
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, TABLE_SCHEMAS
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import canonical_json

NAMESPACE = "huggingface:datasets/corbt/enron-emails/default/train"
LINEAGE_FAILURE = UNKNOWN_LINEAGE_FAILURE
CAPTURE_FORMAT = "pipewhy.enron-capture"


@dataclass(frozen=True)
class Capabilities:
    schema_version: str = "1.0"
    consistency: str = "verified-immutable-git-revision"
    historical_reads: bool = True
    scalar_types: tuple[str, ...] = (
        "nullable-string",
        "nullable-timestamp-us-UTC",
        "nullable-recipient-list-json-v1",
    )
    lineage: str = "unknown"
    failure_injection: bool = False


def _scope(scope: int) -> tuple[int, ...]:
    require_id(scope, "Enron scope")
    if scope not in (0, 1):
        raise ValueError("Unknown Enron discovery scope")
    return (0, 1) if scope == 0 else (1,)


class EnronAdapter:
    """Operate on an explicitly prepared revision; methods never open network URLs."""

    def __init__(self, source: PinnedSource):
        if type(source) is not PinnedSource:
            raise ValueError("Enron adapter requires a prepared pinned source")
        self.source = source

    def capabilities(self) -> Capabilities:
        return Capabilities()

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("Discovery batch size must be a positive integer")
        selected = _scope(scope)
        labels = LabelDictionary()
        labels.intern("corbt/enron-emails")
        labels.intern("train")
        batches = tuple(
            {
                "artifact_id": array("Q", group),
                "parent_id": array(
                    "Q", (NULL_ID if item == 0 else 0 for item in group)
                ),
                "kind_id": array("B", (int(item == 1) for item in group)),
                "name_id": array("Q", group),
            }
            for group in batched(selected, batch_size)
        )
        return Discovery(NAMESPACE, scope, batches, labels.export_arrays(), "COMPLETE")

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 128,
    ) -> Generator[RecordBatch]:
        require_id(artifact_id, "Enron artifact")
        if artifact_id != 1:
            raise ValueError("Enron read requires the train dataset artifact 1")
        if source_version != self.source.manifest.revision:
            raise ValueError("Enron read requires the prepared immutable revision")
        return iter_record_batches(self.source, profile=profile, batch_size=batch_size)

    def lineage(self, scope: int = 0) -> LineageResult:
        _scope(scope)
        edges = {
            name: array("B" if name == "relation_id" else "Q")
            for name in TABLE_SCHEMAS["edges"].columns
        }
        return LineageResult(
            NAMESPACE,
            edges,
            canonical_json([]),
            canonical_json([]),
            "UNKNOWN",
            (LINEAGE_FAILURE,),
        )
