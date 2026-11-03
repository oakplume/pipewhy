"""Discover one configured CSV dataset without inventing source lineage."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from pathlib import Path

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import CsvLimits, CsvSchema, iter_csv_batches
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

CsvCapabilities = SourceCapabilities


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


class CsvAdapter:
    """Describe configured CSV data without reading it until explicitly requested."""

    def __init__(self, source: CsvSource):
        if type(source) is not CsvSource:
            raise ValueError("CSV adapter requires an explicit CsvSource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-local-sha256",
            False,
            tuple(dict.fromkeys(field.kind for field in self.source.schema.fields)),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace, self.source.source_id, "csv", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "csv", scope)

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> Generator[RecordBatch]:
        limits = replace(
            self.source.limits,
            batch_records=read_batch_limit(
                "CSV",
                artifact_id,
                source_version,
                batch_size,
                self.source.limits.batch_records,
            ),
        )
        return iter_csv_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=limits,
            profile=profile,
        )
