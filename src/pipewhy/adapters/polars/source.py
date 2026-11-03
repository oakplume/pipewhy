"""Expose one explicitly configured local Polars dataset."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import (
    PolarsLimits,
    PolarsSchema,
    read_polars_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class PolarsSource:
    source_id: str
    frame: "pl.DataFrame"
    schema: PolarsSchema
    limits: PolarsLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Polars source ID must be a stable ASCII identifier")
        if (
            type(self.schema) is not PolarsSchema
            or type(self.limits) is not PolarsLimits
        ):
            raise ValueError("Polars source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "polars"

    @property
    def namespace(self) -> str:
        return "pipewhy.polars.v1:" + self.source_id


class PolarsAdapter:
    def __init__(self, source: PolarsSource):
        if type(source) is not PolarsSource:
            raise ValueError("Polars adapter requires an explicit PolarsSource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-memory-sha256",
            False,
            tuple(
                dict.fromkeys(
                    "text" if field.dtype == "string" else "int64"
                    for field in self.source.schema.fields
                )
            ),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace, self.source.source_id, "polars", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "polars", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_polars_batches(
            self.source.frame,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(self.source.limits, batch_records=batch_size),
            profile=profile,
        )

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> Generator[RecordBatch]:
        limit = read_batch_limit(
            "Polars",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.batch_records,
        )
        return self._read(source_version, profile, limit)
