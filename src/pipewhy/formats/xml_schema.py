"""Explicit namespace-aware selection for flat XML records."""

from dataclasses import dataclass
from hashlib import sha256
import re
from typing import cast

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json

_LOCAL = re.compile(r"^[A-Za-z_][A-Za-z0-9_.-]*$")


@dataclass(frozen=True)
class XmlName:
    namespace: str
    local: str

    def __post_init__(self) -> None:
        if type(self.namespace) is not str or "|" in self.namespace:
            raise ValueError("XML namespace must be an unambiguous string")
        if type(self.local) is not str or _LOCAL.fullmatch(self.local) is None:
            raise ValueError("Unsupported XML local name")
        self.namespace.encode("utf-8")

    @property
    def expanded(self) -> str:
        return self.namespace + "|" + self.local if self.namespace else self.local

    @property
    def descriptor(self) -> dict[str, str]:
        return {"namespace": self.namespace, "local": self.local}

    @classmethod
    def from_descriptor(cls, value: object) -> "XmlName":
        if type(value) is not dict or set(value) != {"namespace", "local"}:
            raise ValueError("Invalid XML name descriptor")
        data = cast(dict[str, object], value)
        return cls(cast(str, data["namespace"]), cast(str, data["local"]))


@dataclass(frozen=True)
class XmlField:
    field_id: int
    name: XmlName
    location: str
    kind: str
    required: bool = True

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("XML field ID must be a non-sentinel uint64")
        if (
            type(self.name) is not XmlName
            or type(self.location) is not str
            or self.location not in ("attribute", "element")
        ):
            raise ValueError("XML field requires an explicit name and location")
        if type(self.kind) is not str or self.kind not in (
            "text",
            "boolean",
            "int64",
            "uint64",
            "decimal",
        ):
            raise ValueError("Unsupported XML field type")
        if type(self.required) is not bool:
            raise ValueError("XML field presence policy must be boolean")

    @property
    def nullable(self) -> bool:
        return False


@dataclass(frozen=True)
class XmlSchema:
    root: XmlName
    record: XmlName
    fields: tuple[XmlField, ...]

    def __post_init__(self) -> None:
        if type(self.root) is not XmlName or type(self.record) is not XmlName:
            raise ValueError("XML schema requires explicit root and record names")
        if (
            type(self.fields) is not tuple
            or not self.fields
            or any(type(f) is not XmlField for f in self.fields)
        ):
            raise ValueError("XML schema requires immutable fields")
        if len({f.field_id for f in self.fields}) != len(self.fields):
            raise ValueError("XML field IDs must be unique")
        if len({(f.location, f.name) for f in self.fields}) != len(self.fields):
            raise ValueError("XML field selectors must be unique")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.xml-schema",
            "version": 1,
            "root": self.root.descriptor,
            "record": self.record.descriptor,
            "fields": [
                {
                    "id": f.field_id,
                    "name": f.name.descriptor,
                    "location": f.location,
                    "type": f.kind,
                    "required": f.required,
                }
                for f in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, value: object) -> "XmlSchema":
        if type(value) is not dict or any(type(k) is not str for k in value):
            raise ValueError("Invalid XML schema descriptor")
        data = cast(dict[str, object], value)
        if (
            set(data) != {"format", "version", "root", "record", "fields"}
            or type(data["format"]) is not str
            or data["format"] != "pipewhy.xml-schema"
            or type(data["version"]) is not int
            or data["version"] != 1
            or type(data["fields"]) is not list
        ):
            raise ValueError("Invalid XML schema descriptor")
        fields = []
        for value in cast(list[object], data["fields"]):
            if type(value) is not dict or any(type(k) is not str for k in value):
                raise ValueError("Invalid XML field descriptor")
            field = cast(dict[str, object], value)
            if set(field) != {"id", "name", "location", "type", "required"}:
                raise ValueError("Invalid XML field descriptor")
            fields.append(
                XmlField(
                    cast(int, field["id"]),
                    XmlName.from_descriptor(field["name"]),
                    cast(str, field["location"]),
                    cast(str, field["type"]),
                    cast(bool, field["required"]),
                )
            )
        return cls(
            XmlName.from_descriptor(data["root"]),
            XmlName.from_descriptor(data["record"]),
            tuple(fields),
        )


@dataclass(frozen=True)
class XmlLimits:
    source_bytes: int
    token_bytes: int
    record_bytes: int
    field_bytes: int
    field_count: int
    depth: int
    batch_records: int
    batch_words: int
    max_records: int

    def __post_init__(self) -> None:
        if any(
            type(x) is not int or not 1 <= x <= 2**63 - 1
            for x in (
                self.source_bytes,
                self.token_bytes,
                self.record_bytes,
                self.field_bytes,
                self.field_count,
                self.depth,
                self.batch_records,
                self.batch_words,
                self.max_records,
            )
        ):
            raise ValueError("XML limits must be positive signed 64-bit integers")
