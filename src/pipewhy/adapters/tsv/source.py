"""Discover one configured TSV dataset without inventing source lineage."""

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
from pipewhy.formats import CsvLimits, TsvSchema, iter_tsv_batches
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile

TsvCapabilities = SourceCapabilities


@dataclass(frozen=True)
class TsvSource:
    source_id: str
    path: Path
    schema: TsvSchema
    limits: CsvLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("TSV source ID must be a stable ASCII identifier")
        if not isinstance(self.path, Path):
            raise ValueError("TSV source path must be an explicit pathlib.Path")
        if type(self.schema) is not TsvSchema or type(self.limits) is not CsvLimits:
            raise ValueError("TSV source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "tsv"

    @property
    def namespace(self) -> str:
        return "pipewhy.tsv.v1:" + self.source_id


class TsvAdapter:
    """Describe configured TSV data without reading it until explicitly requested."""

    def __init__(self, source: TsvSource):
        if type(source) is not TsvSource:
            raise ValueError("TSV adapter requires an explicit TsvSource")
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
            self.source.namespace, self.source.source_id, "tsv", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "tsv", scope)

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
                "TSV",
                artifact_id,
                source_version,
                batch_size,
                self.source.limits.batch_records,
            ),
        )
        return iter_tsv_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=limits,
            profile=profile,
        )
