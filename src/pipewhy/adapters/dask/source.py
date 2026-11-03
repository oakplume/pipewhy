"""Expose one explicitly configured local Dask dataset."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import dask.dataframe as dd

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import (
    DaskLimits,
    DaskSchema,
    DaskWorkerLimits,
    read_dask_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class DaskSource:
    source_id: str
    frame: "dd.DataFrame"
    schema: DaskSchema
    limits: DaskLimits
    worker_limits: DaskWorkerLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Dask source ID must be a stable ASCII identifier")
        if (
            type(self.schema) is not DaskSchema
            or type(self.limits) is not DaskLimits
            or type(self.worker_limits) is not DaskWorkerLimits
        ):
            raise ValueError("Dask source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "dask"

    @property
    def namespace(self) -> str:
        return "pipewhy.dask.v1:" + self.source_id


class DaskAdapter:
    def __init__(self, source: DaskSource):
        if type(source) is not DaskSource:
            raise ValueError("Dask adapter requires an explicit DaskSource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-local-compute-sha256",
            False,
            tuple(
                dict.fromkeys(
                    "int64" if field.dtype in ("int64", "Int64") else "text"
                    for field in self.source.schema.pandas_schema.fields
                )
            ),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace, self.source.source_id, "dask", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "dask", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_dask_batches(
            self.source.frame,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(
                self.source.limits,
                pandas=replace(self.source.limits.pandas, batch_records=batch_size),
            ),
            worker_limits=self.source.worker_limits,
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
            "Dask",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.pandas.batch_records,
        )
        return self._read(source_version, profile, limit)
