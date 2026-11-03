"""Versioned schema and resource limits for local NumPy arrays."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class NumpySchema:
    field_ids: tuple[int, ...]
    byte_order: str
    dimensions: int
    dtype: str = "int64"

    def __post_init__(self) -> None:
        if type(self.field_ids) is not tuple or not self.field_ids:
            raise ValueError("NumPy schema requires immutable field IDs")
        if any(
            type(field) is not int or not 0 <= field < NULL_ID
            for field in self.field_ids
        ):
            raise ValueError("NumPy field IDs must be non-sentinel uint64 values")
        if len(set(self.field_ids)) != len(self.field_ids):
            raise ValueError("NumPy field IDs must be unique")
        if type(self.dtype) is not str or self.dtype not in (
            "int64",
            "uint64",
            "float64",
            "bool",
        ):
            raise ValueError("Unsupported NumPy dtype")
        allowed_orders = (
            ("not-applicable",) if self.dtype == "bool" else ("little", "big")
        )
        if type(self.byte_order) is not str or self.byte_order not in allowed_orders:
            raise ValueError("NumPy byte order must be explicit for the dtype")
        if type(self.dimensions) is not int or self.dimensions not in (1, 2):
            raise ValueError("NumPy schema requires one or two dimensions")
        if self.dimensions == 1 and len(self.field_ids) != 1:
            raise ValueError("NumPy vectors have one field")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.numpy-schema",
            "version": 1,
            "field_ids": list(self.field_ids),
            "byte_order": self.byte_order,
            "dimensions": self.dimensions,
            "dtype": self.dtype,
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "NumpySchema":
        if type(descriptor) is not dict or set(descriptor) != {
            "format",
            "version",
            "field_ids",
            "byte_order",
            "dimensions",
            "dtype",
        }:
            raise ValueError("Unsupported NumPy schema descriptor")
        data = cast(dict[str, object], descriptor)
        if (
            data["format"] != "pipewhy.numpy-schema"
            or type(data["version"]) is not int
            or data["version"] != 1
            or type(data["dtype"]) is not str
            or type(data["field_ids"]) is not list
        ):
            raise ValueError("Unsupported NumPy schema descriptor")
        return cls(
            tuple(cast(list[int], data["field_ids"])),
            cast(str, data["byte_order"]),
            cast(int, data["dimensions"]),
            data["dtype"],
        )


@dataclass(frozen=True)
class NumpyStructuredField:
    field_id: int
    name: str
    dtype: str
    byte_order: str

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name:
            raise ValueError("Structured field name must be a nonempty string")
        self.name.encode("utf-8")
        NumpySchema((self.field_id,), self.byte_order, 1, self.dtype)


@dataclass(frozen=True)
class NumpyStructuredSchema:
    fields: tuple[NumpyStructuredField, ...]

    def __post_init__(self) -> None:
        if (
            type(self.fields) is not tuple
            or not self.fields
            or any(type(field) is not NumpyStructuredField for field in self.fields)
        ):
            raise ValueError("Structured schema requires immutable fields")
        if len({field.field_id for field in self.fields}) != len(self.fields) or len(
            {field.name for field in self.fields}
        ) != len(self.fields):
            raise ValueError("Structured field identities and names must be unique")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.numpy-structured-schema",
            "version": 1,
            "layout": "packed-v1",
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "dtype": field.dtype,
                    "byte_order": field.byte_order,
                }
                for field in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "NumpyStructuredSchema":
        if type(descriptor) is not dict or set(descriptor) != {
            "format",
            "version",
            "layout",
            "fields",
        }:
            raise ValueError("Unsupported structured NumPy schema descriptor")
        data = cast(dict[str, object], descriptor)
        if (
            data["format"] != "pipewhy.numpy-structured-schema"
            or type(data["version"]) is not int
            or data["version"] != 1
            or data["layout"] != "packed-v1"
            or type(data["fields"]) is not list
        ):
            raise ValueError("Unsupported structured NumPy schema descriptor")
        fields = []
        for value in cast(list[object], data["fields"]):
            if type(value) is not dict or set(value) != {
                "id",
                "name",
                "dtype",
                "byte_order",
            }:
                raise ValueError("Unsupported structured NumPy field descriptor")
            field = cast(dict[str, object], value)
            fields.append(
                NumpyStructuredField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["dtype"]),
                    cast(str, field["byte_order"]),
                )
            )
        return cls(tuple(fields))


@dataclass(frozen=True)
class NumpyLimits:
    rows: int
    columns: int
    staged_bytes: int
    batch_records: int
    batch_words: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or not 1 <= value <= 2**63 - 1
            for value in (
                self.rows,
                self.columns,
                self.staged_bytes,
                self.batch_records,
                self.batch_words,
            )
        ):
            raise ValueError("NumPy limits must be positive signed 64-bit integers")
