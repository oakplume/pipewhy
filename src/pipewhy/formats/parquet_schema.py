"""Explicit field identities and scalar types for a single Parquet file."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class ParquetField:
    field_id: int
    name: str
    kind: str
    nullable: bool = False

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("Parquet field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("Parquet field name must be a nonempty string")
        self.name.encode("utf-8")
        if type(self.kind) is not str or self.kind not in {"int64", "text"}:
            raise ValueError("Unsupported Parquet field type")
        if type(self.nullable) is not bool:
            raise ValueError("Parquet nullable policy must be a boolean")


@dataclass(frozen=True)
class ParquetSchema:
    fields: tuple[ParquetField, ...]

    def __post_init__(self) -> None:
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("Parquet schema requires a nonempty immutable field list")
        if any(type(field) is not ParquetField for field in self.fields):
            raise ValueError("Parquet schema fields must be ParquetField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("Parquet field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("Parquet field IDs must be unique")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.parquet-schema",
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
    def from_descriptor(cls, descriptor: object) -> "ParquetSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported Parquet schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "fields"}
            or type(document["format"]) is not str
            or document["format"] != "pipewhy.parquet-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["fields"]) is not list
        ):
            raise ValueError("Unsupported Parquet schema descriptor")
        fields = []
        for candidate in cast(list[object], document["fields"]):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported Parquet field descriptor")
            field = cast(dict[str, object], candidate)
            if set(field) != {"id", "name", "type", "nullable"}:
                raise ValueError("Unsupported Parquet field descriptor")
            fields.append(
                ParquetField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["type"]),
                    cast(bool, field["nullable"]),
                )
            )
        return cls(tuple(fields))


@dataclass(frozen=True)
class ParquetLimits:
    source_bytes: int
    footer_bytes: int
    thrift_string_bytes: int
    thrift_container_items: int
    field_bytes: int
    field_count: int
    row_groups: int
    batch_records: int
    batch_words: int
    max_records: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or not 1 <= value <= (2**63 - 1)
            for value in (
                self.source_bytes,
                self.footer_bytes,
                self.thrift_string_bytes,
                self.thrift_container_items,
                self.field_bytes,
                self.field_count,
                self.row_groups,
                self.batch_records,
                self.batch_words,
                self.max_records,
            )
        ):
            raise ValueError("Parquet limits must be positive signed 64-bit integers")
