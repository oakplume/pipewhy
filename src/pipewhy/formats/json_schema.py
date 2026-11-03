"""Explicit JSON document framing, fields and resource limits."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.formats.jsonl_schema import JsonlField, JsonlSchema
from pipewhy.snapshots.manifest import canonical_json

JsonField = JsonlField


@dataclass(frozen=True)
class JsonDocumentSchema:
    fields: tuple[JsonField, ...]
    framing: str

    def __post_init__(self) -> None:
        JsonlSchema(self.fields)
        if type(self.framing) is not str or self.framing not in ("object", "array"):
            raise ValueError("JSON document framing must be object or array")

    @property
    def descriptor(self) -> dict[str, object]:
        fields = JsonlSchema(self.fields).descriptor["fields"]
        return {
            "format": "pipewhy.json-document-schema",
            "version": 1,
            "framing": self.framing,
            "fields": fields,
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "JsonDocumentSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported JSON document schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "framing", "fields"}
            or document["format"] != "pipewhy.json-document-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["framing"]) is not str
        ):
            raise ValueError("Unsupported JSON document schema descriptor")
        fields = JsonlSchema.from_descriptor(
            {
                "format": "pipewhy.jsonl-schema",
                "version": 1,
                "fields": document["fields"],
            }
        ).fields
        return cls(fields, document["framing"])


@dataclass(frozen=True)
class JsonDocumentLimits:
    source_bytes: int
    document_bytes: int
    field_bytes: int
    field_count: int
    batch_records: int
    batch_words: int
    max_records: int
    number_bytes: int
    decimal_exponent: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or value < 1
            for value in (
                self.source_bytes,
                self.document_bytes,
                self.field_bytes,
                self.field_count,
                self.batch_records,
                self.batch_words,
                self.max_records,
                self.number_bytes,
                self.decimal_exponent,
            )
        ):
            raise ValueError("JSON document resource limits must be positive integers")
