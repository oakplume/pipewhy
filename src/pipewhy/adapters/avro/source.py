"""Expose one explicitly configured local Avro dataset."""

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
from pipewhy.formats import (
    AvroLimits,
    AvroSchema,
    AvroWorkerLimits,
    read_avro_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class AvroSource:
    source_id: str
    path: Path
    schema: AvroSchema
    limits: AvroLimits
    worker_limits: AvroWorkerLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("Avro source ID must be a stable ASCII identifier")
        if not isinstance(self.path, Path):
            raise ValueError("Avro source path must be an explicit pathlib.Path")
        if (
            type(self.schema) is not AvroSchema
            or type(self.limits) is not AvroLimits
            or type(self.worker_limits) is not AvroWorkerLimits
        ):
            raise ValueError("Avro source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "avro"

    @property
    def namespace(self) -> str:
        return "pipewhy.avro.v1:" + self.source_id


class AvroAdapter:
    def __init__(self, source: AvroSource):
        if type(source) is not AvroSource:
            raise ValueError("Avro adapter requires an explicit AvroSource")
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
            self.source.namespace, self.source.source_id, "avro", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "avro", scope)

    def _read(
        self, source_version: str, profile: Profile | str, batch_size: int
    ) -> Generator[RecordBatch]:
        yield from read_avro_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(self.source.limits, batch_records=batch_size),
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
            "Avro",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.batch_records,
        )
        return self._read(source_version, profile, limit)
