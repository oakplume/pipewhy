"""Shared input boundaries for structured format readers."""

from pipewhy.formats.source import (
    LocalSourceError,
    SourceError,
    SourceOpener,
    verified_local_file,
)
from pipewhy.formats.csv_reader import (
    CsvReadError,
    csv_field_character_limit,
    iter_csv_batches,
)
from pipewhy.formats.csv_schema import CsvField, CsvLimits, CsvSchema
from pipewhy.formats.jsonl_reader import JsonlReadError, iter_jsonl_batches
from pipewhy.formats.jsonl_schema import JsonlField, JsonlLimits, JsonlSchema
from pipewhy.formats.json_reader import (
    JsonDocumentReadError,
    iter_json_document_batches,
)
from pipewhy.formats.json_schema import (
    JsonDocumentLimits,
    JsonDocumentSchema,
    JsonField,
)

__all__ = [
    "CsvField",
    "CsvLimits",
    "CsvReadError",
    "CsvSchema",
    "JsonDocumentLimits",
    "JsonDocumentReadError",
    "JsonDocumentSchema",
    "JsonField",
    "JsonlField",
    "JsonlLimits",
    "JsonlReadError",
    "JsonlSchema",
    "LocalSourceError",
    "SourceError",
    "SourceOpener",
    "csv_field_character_limit",
    "iter_csv_batches",
    "iter_json_document_batches",
    "iter_jsonl_batches",
    "verified_local_file",
]
