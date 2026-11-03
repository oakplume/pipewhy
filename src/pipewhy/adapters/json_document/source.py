"""Expose one explicitly framed JSON document dataset."""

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
    JsonDocumentLimits,
    JsonDocumentSchema,
    iter_json_document_batches,
)
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class JsonDocumentSource:
    source_id: str
    path: Path
    schema: JsonDocumentSchema
    limits: JsonDocumentLimits

    def __post_init__(self) -> None:
        if not valid_source_id(self.source_id):
            raise ValueError(
                "JSON document source ID must be a stable ASCII identifier"
            )
        if not isinstance(self.path, Path):
            raise ValueError(
                "JSON document source path must be an explicit pathlib.Path"
            )
        if (
            type(self.schema) is not JsonDocumentSchema
            or type(self.limits) is not JsonDocumentLimits
        ):
            raise ValueError(
                "JSON document source requires an explicit schema and limits"
            )

    @property
    def kind(self) -> str:
        return "json-document"

    @property
    def namespace(self) -> str:
        return "pipewhy.json-document.v1:" + self.source_id


class JsonDocumentAdapter:
    def __init__(self, source: JsonDocumentSource):
        if type(source) is not JsonDocumentSource:
            raise ValueError(
                "JSON document adapter requires an explicit JsonDocumentSource"
            )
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
            self.source.namespace,
            self.source.source_id,
            "json-document",
            scope,
            batch_size,
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        return unknown_lineage(self.source.namespace, "json-document", scope)

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> Generator[RecordBatch]:
        limit = read_batch_limit(
            "JSON document",
            artifact_id,
            source_version,
            batch_size,
            self.source.limits.batch_records,
        )
        return iter_json_document_batches(
            self.source.path,
            sha256_hex=source_version,
            schema=self.source.schema,
            limits=replace(self.source.limits, batch_records=limit),
            profile=profile,
        )
