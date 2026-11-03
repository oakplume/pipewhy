"""Explicit schema and bounds for flat JSON Lines records."""

from dataclasses import dataclass
from hashlib import sha256
from typing import TypedDict, cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


class _JsonlFieldDescriptor(TypedDict):
    id: int
    name: str
    type: str
    required: bool
    nullable: bool


class _JsonlSchemaDescriptor(TypedDict):
    format: str
    version: int
    fields: list[_JsonlFieldDescriptor]


@dataclass(frozen=True)
class JsonlField:
    field_id: int
    name: str
    kind: str
    required: bool = True
    nullable: bool = False

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("JSON Lines field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("JSON Lines field name must be a nonempty string")
        self.name.encode("utf-8")
        if type(self.kind) is not str or self.kind not in (
            "text",
            "boolean",
            "int64",
            "uint64",
            "decimal",
        ):
            raise ValueError("Unsupported JSON Lines field type")
        if type(self.required) is not bool or type(self.nullable) is not bool:
            raise ValueError("JSON Lines presence and null policies must be boolean")


@dataclass(frozen=True)
class JsonlSchema:
    fields: tuple[JsonlField, ...]

    def __post_init__(self) -> None:
        if (
            type(self.fields) is not tuple
            or not self.fields
            or any(type(field) is not JsonlField for field in self.fields)
        ):
            raise ValueError(
                "JSON Lines schema requires an immutable nonempty field list"
            )
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("JSON Lines field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("JSON Lines field IDs must be unique")

    @property
    def descriptor(self) -> _JsonlSchemaDescriptor:
        return {
            "format": "pipewhy.jsonl-schema",
            "version": 1,
            "fields": [
                {
                    "id": f.field_id,
                    "name": f.name,
                    "type": f.kind,
                    "required": f.required,
                    "nullable": f.nullable,
                }
                for f in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "JsonlSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported JSON Lines schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "fields"}
            or document["format"] != "pipewhy.jsonl-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["fields"]) is not list
        ):
            raise ValueError("Unsupported JSON Lines schema descriptor")
        fields = []
        for candidate in cast(list[object], document["fields"]):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported JSON Lines field descriptor")
            field = cast(dict[str, object], candidate)
            if set(field) != {"id", "name", "type", "required", "nullable"}:
                raise ValueError("Unsupported JSON Lines field descriptor")
            field_id, name, kind, required, nullable = (
                field["id"],
                field["name"],
                field["type"],
                field["required"],
                field["nullable"],
            )
            if (
                type(field_id) is not int
                or type(name) is not str
                or type(kind) is not str
                or type(required) is not bool
                or type(nullable) is not bool
            ):
                raise ValueError("Unsupported JSON Lines field descriptor")
            fields.append(JsonlField(field_id, name, kind, required, nullable))
        return cls(tuple(fields))


@dataclass(frozen=True)
class JsonlLimits:
    source_bytes: int
    line_bytes: int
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
                self.line_bytes,
                self.field_bytes,
                self.field_count,
                self.batch_records,
                self.batch_words,
                self.max_records,
                self.number_bytes,
                self.decimal_exponent,
            )
        ):
            raise ValueError("JSON Lines resource limits must be positive integers")
