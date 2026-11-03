"""Expose one configured flat JSON Lines dataset."""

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
from pipewhy.formats import JsonlLimits, JsonlSchema, iter_jsonl_batches
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class JsonlSource:
    source_id: str
    path: Path
    schema: JsonlSchema
    limits: JsonlLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError("JSON Lines source ID must be a stable ASCII identifier")
        if not isinstance(self.path, Path):
            raise ValueError("JSON Lines source path must be an explicit pathlib.Path")
        if type(self.schema) is not JsonlSchema or type(self.limits) is not JsonlLimits:
            raise ValueError("JSON Lines source requires an explicit schema and limits")

    @property
    def kind(self) -> str:
        return "jsonl"

    @property
    def namespace(self) -> str:
        return "pipewhy.jsonl.v1:" + self.source_id


class JsonlAdapter:
    def __init__(self, source: JsonlSource):
        if type(source) is not JsonlSource:
            raise ValueError("JSON Lines adapter requires an explicit JsonlSource")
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
            self.source.namespace, self.source.source_id, "jsonl", scope, batch_size
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "jsonl", scope)

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> Generator[RecordBatch]:
        return iter_jsonl_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(
                self.source.limits,
                batch_records=read_batch_limit(
                    "JSON Lines",
                    artifact_id,
                    source_version,
                    batch_size,
                    self.source.limits.batch_records,
                ),
            ),
            profile=profile,
        )
