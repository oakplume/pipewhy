"""Explicit schemas and limits for Avro object-container records."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Avro schema contains a duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(value: str) -> object:
    raise ValueError("Avro schema contains a non-JSON constant")


def _name(value: object, *, qualified: bool = False) -> bool:
    return type(value) is str and all(
        _NAME.fullmatch(part) is not None
        for part in (value.split(".") if qualified else [value])
    )


def _writer_fields(schema: object) -> dict[str, tuple[str, bool]]:
    if type(schema) is not dict:
        raise ValueError("Avro writer schema must be a record")
    record = cast(dict[str, object], schema)
    if (
        not {"type", "name", "fields"} <= set(record)
        or set(record) - {"type", "name", "namespace", "doc", "fields"}
        or record["type"] != "record"
        or not _name(record["name"], qualified=True)
        or ("namespace" in record and not _name(record["namespace"], qualified=True))
        or ("doc" in record and type(record["doc"]) is not str)
        or type(record["fields"]) is not list
        or not record["fields"]
    ):
        raise ValueError("Unsupported Avro writer record schema")
    fields: dict[str, tuple[str, bool]] = {}
    for item in cast(list[object], record["fields"]):
        if type(item) is not dict:
            raise ValueError("Unsupported Avro writer field")
        field = cast(dict[str, object], item)
        if (
            not {"name", "type"} <= set(field)
            or set(field) - {"name", "type", "doc"}
            or not _name(field["name"])
            or ("doc" in field and type(field["doc"]) is not str)
        ):
            raise ValueError("Unsupported Avro writer field")
        name = cast(str, field["name"])
        if name in fields:
            raise ValueError("Avro writer field names must be unique")
        field_type = field["type"]
        nullable = False
        if type(field_type) is list:
            branches = cast(list[object], field_type)
            if len(branches) != 2 or branches.count("null") != 1:
                raise ValueError("Unsupported Avro union")
            field_type = branches[0] if branches[1] == "null" else branches[1]
            nullable = True
        if type(field_type) is not str or field_type not in ("long", "string"):
            raise ValueError("Unsupported Avro writer field type")
        fields[name] = (field_type, nullable)
    return fields


@dataclass(frozen=True)
class AvroField:
    field_id: int
    name: str
    kind: str
    nullable: bool = False

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("Avro field ID must be a non-sentinel uint64")
        if not _name(self.name):
            raise ValueError("Avro field name must be a valid Avro name")
        if type(self.kind) is not str or self.kind not in ("long", "string"):
            raise ValueError("Unsupported Avro field type")
        if type(self.nullable) is not bool:
            raise ValueError("Avro nullable policy must be a boolean")


@dataclass(frozen=True)
class AvroSchema:
    writer_schema: str
    fields: tuple[AvroField, ...]
    codecs: tuple[str, ...]
    allow_apache_legacy_deflate: bool = False

    def __post_init__(self) -> None:
        if type(self.writer_schema) is not str:
            raise ValueError("Avro writer schema must be JSON text")
        try:
            schema = json.loads(
                self.writer_schema,
                object_pairs_hook=_unique_pairs,
                parse_constant=_reject_constant,
            )
        except (json.JSONDecodeError, RecursionError) as error:
            raise ValueError("Invalid Avro writer schema JSON") from error
        available = _writer_fields(schema)
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("Avro schema requires selected fields")
        if any(type(field) is not AvroField for field in self.fields):
            raise ValueError("Avro selected fields must be AvroField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("Avro selected field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("Avro selected field IDs must be unique")
        if any(
            available.get(field.name) != (field.kind, field.nullable)
            for field in self.fields
        ):
            raise ValueError("Avro selected fields must match the exact writer schema")
        if (
            type(self.codecs) is not tuple
            or not self.codecs
            or any(
                type(codec) is not str or codec not in ("null", "deflate")
                for codec in self.codecs
            )
            or len(set(self.codecs)) != len(self.codecs)
        ):
            raise ValueError("Avro codec policy must list unique supported codecs")
        if type(self.allow_apache_legacy_deflate) is not bool or (
            self.allow_apache_legacy_deflate and "deflate" not in self.codecs
        ):
            raise ValueError("Invalid Avro legacy deflate compatibility policy")
        object.__setattr__(
            self, "writer_schema", canonical_json(schema).decode("utf-8")
        )

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.avro-schema",
            "version": 1,
            "writer_schema": json.loads(self.writer_schema),
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "type": field.kind,
                    "nullable": field.nullable,
                }
                for field in self.fields
            ],
            "codecs": list(self.codecs),
            "allow_apache_legacy_deflate": self.allow_apache_legacy_deflate,
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "AvroSchema":
        if type(descriptor) is not dict:
            raise ValueError("Unsupported Avro schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document)
            != {
                "format",
                "version",
                "writer_schema",
                "fields",
                "codecs",
                "allow_apache_legacy_deflate",
            }
            or document["format"] != "pipewhy.avro-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["writer_schema"]) is not dict
            or type(document["fields"]) is not list
            or type(document["codecs"]) is not list
        ):
            raise ValueError("Unsupported Avro schema descriptor")
        fields = []
        for item in cast(list[object], document["fields"]):
            if type(item) is not dict:
                raise ValueError("Unsupported Avro field descriptor")
            field = cast(dict[str, object], item)
            if set(field) != {"id", "name", "type", "nullable"}:
                raise ValueError("Unsupported Avro field descriptor")
            fields.append(
                AvroField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["type"]),
                    cast(bool, field["nullable"]),
                )
            )
        try:
            writer_schema = canonical_json(document["writer_schema"]).decode("utf-8")
        except (TypeError, ValueError, UnicodeError) as error:
            raise ValueError("Invalid Avro writer schema descriptor") from error
        return cls(
            writer_schema,
            tuple(fields),
            tuple(cast(list[str], document["codecs"])),
            cast(bool, document["allow_apache_legacy_deflate"]),
        )


@dataclass(frozen=True)
class AvroLimits:
    source_bytes: int
    metadata_bytes: int
    metadata_entries: int
    schema_bytes: int
    schema_depth: int
    field_count: int
    compressed_block_bytes: int
    decompressed_block_bytes: int
    block_records: int
    max_records: int
    field_bytes: int
    batch_records: int
    batch_words: int

    def __post_init__(self) -> None:
        if any(
            type(value) is not int or not 1 <= value <= 2**63 - 1
            for value in (
                self.source_bytes,
                self.metadata_bytes,
                self.metadata_entries,
                self.schema_bytes,
                self.schema_depth,
                self.field_count,
                self.compressed_block_bytes,
                self.decompressed_block_bytes,
                self.block_records,
                self.max_records,
                self.field_bytes,
                self.batch_records,
                self.batch_words,
            )
        ):
            raise ValueError("Avro limits must be positive signed 64-bit integers")
