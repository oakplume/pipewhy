"""Expose one explicitly configured local Pandas dataset."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import (
    PandasLimits,
    PandasSeriesSchema,
    read_pandas_series_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class PandasSeriesSource:
    source_id: str
    series: "pd.Series"
    schema: PandasSeriesSchema
    limits: PandasLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Pandas source ID must be a stable ASCII identifier")
        if (
            type(self.schema) is not PandasSeriesSchema
            or type(self.limits) is not PandasLimits
        ):
            raise ValueError("Pandas source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "pandas-series"

    @property
    def namespace(self) -> str:
        return "pipewhy.pandas-series.v1:" + self.source_id


class PandasSeriesAdapter:
    def __init__(self, source: PandasSeriesSource):
        if type(source) is not PandasSeriesSource:
            raise ValueError("Pandas adapter requires an explicit PandasSeriesSource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-memory-sha256",
            False,
            tuple(
                dict.fromkeys(
                    {
                        "string-python": "text",
                        "category-string": "text",
                        "datetime-us-utc": "timestamp",
                        "datetime-us-zoneinfo": "timestamp",
                        "int64": "int64",
                        "Int64": "int64",
                        "uint64": "uint64",
                        "UInt64": "uint64",
                        "float64": "float64",
                        "Float64": "float64",
                        "bool": "bool",
                        "boolean": "bool",
                    }[field.dtype]
                    for field in self.source.schema.fields
                )
            ),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace,
            self.source.source_id,
            "pandas-series",
            scope,
            batch_size,
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "pandas-series", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_pandas_series_batches(
            self.source.series,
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
            "Pandas",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.batch_records,
        )
        return self._read(source_version, profile, limit)
