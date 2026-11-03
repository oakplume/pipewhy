"""Explicit field identities and scalar types for a single Orc file."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class OrcField:
    field_id: int
    name: str
    kind: str
    nullable: bool = False

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("Orc field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("Orc field name must be a nonempty string")
        self.name.encode("utf-8")
        if type(self.kind) is not str or self.kind not in {"int64", "text"}:
            raise ValueError("Unsupported Orc field type")
        if type(self.nullable) is not bool:
            raise ValueError("Orc nullable policy must be a boolean")


@dataclass(frozen=True)
class OrcSchema:
    fields: tuple[OrcField, ...]

    def __post_init__(self) -> None:
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("Orc schema requires a nonempty immutable field list")
        if any(type(field) is not OrcField for field in self.fields):
            raise ValueError("Orc schema fields must be OrcField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("Orc field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("Orc field IDs must be unique")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.orc-schema",
            "version": 1,
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "type": field.kind,
                    "nullable": field.nullable,
                }
                for field in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "OrcSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported Orc schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "fields"}
            or type(document["format"]) is not str
            or document["format"] != "pipewhy.orc-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["fields"]) is not list
        ):
            raise ValueError("Unsupported Orc schema descriptor")
        fields = []
        for candidate in cast(list[object], document["fields"]):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported Orc field descriptor")
            field = cast(dict[str, object], candidate)
            if set(field) != {"id", "name", "type", "nullable"}:
                raise ValueError("Unsupported Orc field descriptor")
            fields.append(
                OrcField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["type"]),
                    cast(bool, field["nullable"]),
                )
            )
        return cls(tuple(fields))


@dataclass(frozen=True)
class OrcLimits:
    source_bytes: int
    metadata_bytes: int
    footer_decoded_bytes: int
    compression_chunk_bytes: int
    stripe_records: int
    stripe_count: int
    field_bytes: int
    field_count: int
    postscript_bytes: int
    batch_records: int
    batch_words: int
    max_records: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or not 1 <= value <= (2**63 - 1)
            for value in (
                self.source_bytes,
                self.metadata_bytes,
                self.footer_decoded_bytes,
                self.compression_chunk_bytes,
                self.stripe_records,
                self.stripe_count,
                self.field_bytes,
                self.field_count,
                self.postscript_bytes,
                self.batch_records,
                self.batch_words,
                self.max_records,
            )
        ):
            raise ValueError("Orc limits must be positive signed 64-bit integers")
