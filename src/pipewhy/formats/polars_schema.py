"""Explicit field identities and scalar types for a Polars DataFrame."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class PolarsField:
    field_id: int
    name: str
    dtype: str
    nullable: bool = False

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("Polars field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("Polars field name must be a nonempty string")
        self.name.encode("utf-8")
        if type(self.dtype) is not str or self.dtype not in {
            "int64",
            "string",
        }:
            raise ValueError("Unsupported polars column dtype")
        if type(self.nullable) is not bool:
            raise ValueError("Unsupported polars null policy")


@dataclass(frozen=True)
class PolarsSchema:
    fields: tuple[PolarsField, ...]

    def __post_init__(self) -> None:
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("Polars schema requires a nonempty immutable field list")
        if any(type(field) is not PolarsField for field in self.fields):
            raise ValueError("Polars schema fields must be PolarsField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("Polars field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("Polars field IDs must be unique")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.polars-schema",
            "version": 1,
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "dtype": field.dtype,
                    "nullable": field.nullable,
                }
                for field in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "PolarsSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported Polars schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "fields"}
            or type(document["format"]) is not str
            or document["format"] != "pipewhy.polars-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["fields"]) is not list
        ):
            raise ValueError("Unsupported Polars schema descriptor")
        fields = []
        for candidate in cast(list[object], document["fields"]):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported Polars field descriptor")
            field = cast(dict[str, object], candidate)
            if set(field) != {"id", "name", "dtype", "nullable"}:
                raise ValueError("Unsupported Polars field descriptor")
            fields.append(
                PolarsField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["dtype"]),
                    cast(bool, field["nullable"]),
                )
            )
        return cls(tuple(fields))


@dataclass(frozen=True)
class PolarsLimits:
    rows: int
    columns: int
    field_bytes: int
    staged_bytes: int
    batch_records: int
    batch_words: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or not 1 <= value <= 2**63 - 1
            for value in (
                self.rows,
                self.columns,
                self.field_bytes,
                self.staged_bytes,
                self.batch_records,
                self.batch_words,
            )
        ):
            raise ValueError("Polars limits must be positive signed 64-bit integers")
