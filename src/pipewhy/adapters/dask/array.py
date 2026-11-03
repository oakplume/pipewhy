"""Expose one explicitly configured local Dask dataset."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import dask.array as da

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import (
    DaskArrayLimits,
    DaskArraySchema,
    DaskWorkerLimits,
    read_dask_array_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class DaskArraySource:
    source_id: str
    source_array: "da.Array"
    schema: DaskArraySchema
    limits: DaskArrayLimits
    worker_limits: DaskWorkerLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Dask source ID must be a stable ASCII identifier")
        if (
            type(self.schema) is not DaskArraySchema
            or type(self.limits) is not DaskArrayLimits
            or type(self.worker_limits) is not DaskWorkerLimits
        ):
            raise ValueError("Dask source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "dask-array"

    @property
    def namespace(self) -> str:
        return "pipewhy.dask-array.v1:" + self.source_id


class DaskArrayAdapter:
    def __init__(self, source: DaskArraySource):
        if type(source) is not DaskArraySource:
            raise ValueError("Dask adapter requires an explicit DaskArraySource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-local-compute-sha256",
            False,
            (self.source.schema.numpy_schema.dtype,),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace,
            self.source.source_id,
            "dask-array",
            scope,
            batch_size,
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "dask-array", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_dask_array_batches(
            self.source.source_array,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(
                self.source.limits,
                numpy=replace(self.source.limits.numpy, batch_records=batch_size),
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
            self.source.limits.numpy.batch_records,
        )
        return self._read(source_version, profile, limit)
