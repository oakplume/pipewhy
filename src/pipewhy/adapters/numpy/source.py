"""Expose one explicitly configured local Numpy dataset."""

from collections.abc import Generator
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import numpy as np

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.single_dataset import (
    SourceCapabilities,
    discover,
    read_batch_limit,
    unknown_lineage,
    valid_source_id,
)
from pipewhy.formats import (
    NumpyLimits,
    NumpySchema,
    read_numpy_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class NumpySource:
    source_id: str
    source_array: "np.ndarray"
    schema: NumpySchema
    limits: NumpyLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Numpy source ID must be a stable ASCII identifier")
        if type(self.schema) is not NumpySchema or type(self.limits) is not NumpyLimits:
            raise ValueError("Numpy source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "numpy"

    @property
    def namespace(self) -> str:
        return "pipewhy.numpy.v1:" + self.source_id


class NumpyAdapter:
    def __init__(self, source: NumpySource):
        if type(source) is not NumpySource:
            raise ValueError("Numpy adapter requires an explicit NumpySource")
        self.source = source

    def capabilities(self) -> SourceCapabilities:
        return SourceCapabilities(
            "1.0",
            "verified-memory-sha256",
            False,
            (self.source.schema.dtype,),
            "configured-scope-only",
            "unknown",
        )

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        return discover(
            self.source.namespace, self.source.source_id, "numpy", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "numpy", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_numpy_batches(
            self.source.source_array,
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
            "Numpy",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.batch_records,
        )
        return self._read(source_version, profile, limit)
