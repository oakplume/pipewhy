"""Discover one configured CSV dataset without inventing source lineage."""

from array import array
from collections.abc import Generator
from dataclasses import dataclass, replace
from itertools import batched
from pathlib import Path
import re

from pipewhy.adapters.contracts import Discovery, LineageResult, UNKNOWN_LINEAGE_FAILURE
from pipewhy.formats import CsvLimits, CsvSchema, iter_csv_batches
from pipewhy.model.identities import require_id, require_sha256
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, TABLE_SCHEMAS
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots.manifest import canonical_json


def valid_source_id(value: object) -> bool:
    return (
        type(value) is str
        and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value) is not None
    )


@dataclass(frozen=True)
class CsvSource:
    source_id: str
    path: Path
    schema: CsvSchema
    limits: CsvLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("CSV source ID must be a stable ASCII identifier")
        if not isinstance(self.path, Path):
            raise ValueError("CSV source path must be an explicit pathlib.Path")
        if type(self.schema) is not CsvSchema or type(self.limits) is not CsvLimits:
            raise ValueError("CSV source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "csv"

    @property
    def namespace(self) -> str:
        return "pipewhy.csv.v1:" + self.source_id


@dataclass(frozen=True)
class CsvCapabilities:
    schema_version: str
    consistency: str
    historical_reads: bool
    scalar_types: tuple[str, ...]
    discovery: str
    lineage: str


def _scope(scope: int) -> tuple[int, ...]:
    require_id(scope, "CSV scope")
    if scope not in (0, 1):
        raise ValueError("Unknown CSV discovery scope")
    return (0, 1) if scope == 0 else (1,)


class CsvAdapter:
    """Describe configured CSV data without reading it until explicitly requested."""

    def __init__(self, source: CsvSource):
        if type(source) is not CsvSource:
            raise ValueError("CSV adapter requires an explicit CsvSource")
        self.source = source

    def capabilities(self) -> CsvCapabilities:
        return CsvCapabilities(
            "1.0",
            "verified-local-sha256",
            False,
            tuple(dict.fromkeys(field.kind for field in self.source.schema.fields)),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        selected = _scope(scope)
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("CSV discovery batch size must be a positive integer")
        labels = LabelDictionary()
        labels.intern("csv:" + self.source.source_id)
        labels.intern("records")
        batches = tuple(
            {
                "artifact_id": array("Q", group),
                "parent_id": array(
                    "Q", (NULL_ID if item == 0 else 0 for item in group)
                ),
                "kind_id": array("B", (int(item == 1) for item in group)),
                "name_id": array("Q", group),
            }
            for group in batched(selected, min(batch_size, len(selected)))
        )
        return Discovery(
            self.source.namespace, scope, batches, labels.export_arrays(), "COMPLETE"
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        _scope(scope)
        edges = {
            name: array("B" if name == "relation_id" else "Q")
            for name in TABLE_SCHEMAS["edges"].columns
        }
        return LineageResult(
            self.source.namespace,
            edges,
            canonical_json([]),
            canonical_json([]),
            "UNKNOWN",
            (UNKNOWN_LINEAGE_FAILURE,),
        )

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> Generator[RecordBatch]:
        require_id(artifact_id, "CSV artifact")
        if artifact_id != 1:
            raise ValueError("CSV read requires the configured records artifact")
        require_sha256(source_version, "CSV source version")
        if type(batch_size) is not int or batch_size < 1:
            raise ValueError("CSV read batch size must be a positive integer")
        limits = replace(
            self.source.limits,
            batch_records=min(batch_size, self.source.limits.batch_records),
        )
        return iter_csv_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=limits,
            profile=profile,
        )
