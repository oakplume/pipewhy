"""Explicit CSV interpretation and resource limits."""

from dataclasses import dataclass
from hashlib import sha256
from typing import TypedDict, cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json

CSV_TYPES = frozenset(
    {"text", "boolean", "decimal", "float64", "timestamp"}
    | {f"{prefix}{width}" for prefix in ("int", "uint") for width in (8, 16, 32, 64)}
)


class _CsvFieldDescriptor(TypedDict):
    id: int
    name: str
    type: str
    nullable: bool
    null_markers: list[str]


class _CsvSchemaDescriptor(TypedDict):
    format: str
    version: int
    encoding: str
    fields: list[_CsvFieldDescriptor]


@dataclass(frozen=True)
class CsvField:
    field_id: int
    name: str
    kind: str
    nullable: bool = False
    null_markers: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("CSV field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("CSV field names must be nonempty strings")
        self.name.encode("utf-8")
        if type(self.kind) is not str or self.kind not in CSV_TYPES:
            raise ValueError("Unsupported CSV field type")
        if type(self.nullable) is not bool or type(self.null_markers) is not tuple:
            raise ValueError("CSV null policy requires a boolean and immutable markers")
        if any(type(marker) is not str for marker in self.null_markers):
            raise ValueError("CSV null markers must be strings")
        if len(set(self.null_markers)) != len(self.null_markers):
            raise ValueError("CSV null markers must be unique")
        for marker in self.null_markers:
            marker.encode("utf-8")


@dataclass(frozen=True)
class CsvSchema:
    fields: tuple[CsvField, ...]
    encoding: str = "utf-8"

    def __post_init__(self) -> None:
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("CSV schema requires an immutable nonempty field list")
        if any(type(field) is not CsvField for field in self.fields):
            raise ValueError("CSV schema fields must be CsvField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("CSV field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("CSV field IDs must be unique")
        if type(self.encoding) is not str or self.encoding not in (
            "utf-8",
            "utf-8-sig",
        ):
            raise ValueError("Unsupported CSV encoding")

    @property
    def descriptor(self) -> _CsvSchemaDescriptor:
        """Return a fresh canonicalizable representation of this schema."""
        return {
            "format": "pipewhy.csv-schema",
            "version": 1,
            "encoding": self.encoding,
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "type": field.kind,
                    "nullable": field.nullable,
                    "null_markers": list(field.null_markers),
                }
                for field in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "CsvSchema":
        """Reconstruct a schema only from the complete supported descriptor."""
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported CSV schema descriptor")
        document = cast(dict[str, object], descriptor)
        if set(document) != {"format", "version", "encoding", "fields"}:
            raise ValueError("Unsupported CSV schema descriptor")
        version, encoding, raw_fields = (
            document["version"],
            document["encoding"],
            document["fields"],
        )
        if (
            type(document["format"]) is not str
            or document["format"] != "pipewhy.csv-schema"
            or type(version) is not int
            or version != 1
            or type(encoding) is not str
            or type(raw_fields) is not list
        ):
            raise ValueError("Unsupported CSV schema descriptor")
        fields = []
        for candidate in cast(list[object], raw_fields):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported CSV field descriptor")
            field = cast(dict[str, object], candidate)
            if set(field) != {"id", "name", "type", "nullable", "null_markers"}:
                raise ValueError("Unsupported CSV field descriptor")
            field_id, name, kind, nullable, markers = (
                field["id"],
                field["name"],
                field["type"],
                field["nullable"],
                field["null_markers"],
            )
            if (
                type(field_id) is not int
                or type(name) is not str
                or type(kind) is not str
                or type(nullable) is not bool
                or type(markers) is not list
            ):
                raise ValueError("Unsupported CSV field descriptor")
            values = cast(list[object], markers)
            if any(type(marker) is not str for marker in values):
                raise ValueError("Unsupported CSV field descriptor")
            fields.append(
                CsvField(
                    field_id,
                    name,
                    kind,
                    nullable,
                    tuple(str(marker) for marker in values),
                )
            )
        return cls(tuple(fields), encoding=encoding)


@dataclass(frozen=True)
class CsvLimits:
    source_bytes: int
    record_bytes: int
    field_bytes: int
    field_count: int
    batch_records: int
    batch_words: int
    max_records: int

    def __post_init__(self) -> None:
        for value in (
            self.source_bytes,
            self.record_bytes,
            self.field_bytes,
            self.field_count,
            self.batch_records,
            self.batch_words,
            self.max_records,
        ):
            if type(value) is not int or value < 1:
                raise ValueError("CSV resource limits must be positive integers")
