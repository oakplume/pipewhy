"""Explicit field identities and scalar types for a pandas DataFrame."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast
import re

from pipewhy.model.tables import NULL_ID
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class PandasField:
    field_id: int
    name: str
    dtype: str
    nullable: bool = False
    categories: tuple[str, ...] | None = None
    ordered: bool | None = None
    timezone_key: str | None = None

    def __post_init__(self) -> None:
        if type(self.field_id) is not int or not 0 <= self.field_id < NULL_ID:
            raise ValueError("Pandas field ID must be a non-sentinel uint64")
        if type(self.name) is not str or not self.name:
            raise ValueError("Pandas field name must be a nonempty string")
        self.name.encode("utf-8")
        if type(self.dtype) is not str or self.dtype not in {
            "int64",
            "Int64",
            "uint64",
            "UInt64",
            "float64",
            "Float64",
            "bool",
            "boolean",
            "string-python",
            "datetime-us-utc",
            "datetime-us-zoneinfo",
            "category-string",
        }:
            raise ValueError("Unsupported pandas column dtype")
        if type(self.nullable) is not bool or (
            self.dtype in ("int64", "uint64", "float64", "bool") and self.nullable
        ):
            raise ValueError("Unsupported pandas null policy")
        if self.dtype == "category-string":
            if type(self.categories) is not tuple or type(self.ordered) is not bool:
                raise ValueError("Pandas categories and ordering must be explicit")
            if any(type(value) is not str for value in self.categories) or len(
                set(self.categories)
            ) != len(self.categories):
                raise ValueError("Pandas categories must be unique strings")
            for value in self.categories:
                value.encode("utf-8")
        elif self.categories is not None or self.ordered is not None:
            raise ValueError("Only categorical fields may define categories")
        if self.dtype == "datetime-us-zoneinfo":
            if type(self.timezone_key) is not str or not self.timezone_key:
                raise ValueError("Pandas timezone key must be explicit")
            if any(
                part in ("", ".", "..")
                or re.fullmatch(r"[A-Za-z0-9._+-]+", part) is None
                for part in self.timezone_key.split("/")
            ):
                raise ValueError("Unsupported pandas timezone key")
        elif self.timezone_key is not None:
            raise ValueError("Only zoneinfo timestamps may define a timezone key")


@dataclass(frozen=True)
class PandasSchema:
    fields: tuple[PandasField, ...]
    index_policy: str = "exclude-v1"

    def __post_init__(self) -> None:
        if type(self.fields) is not tuple or not self.fields:
            raise ValueError("Pandas schema requires a nonempty immutable field list")
        if any(type(field) is not PandasField for field in self.fields):
            raise ValueError("Pandas schema fields must be PandasField instances")
        if len({field.name for field in self.fields}) != len(self.fields):
            raise ValueError("Pandas field names must be unique")
        if len({field.field_id for field in self.fields}) != len(self.fields):
            raise ValueError("Pandas field IDs must be unique")
        if type(self.index_policy) is not str or self.index_policy != "exclude-v1":
            raise ValueError("Unsupported pandas index policy")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.pandas-schema",
            "version": 1,
            "index_policy": self.index_policy,
            "fields": [
                {
                    "id": field.field_id,
                    "name": field.name,
                    "dtype": field.dtype,
                    "nullable": field.nullable,
                    **(
                        {"categories": list(field.categories), "ordered": field.ordered}
                        if field.categories is not None
                        else {}
                    ),
                    **(
                        {"timezone_key": field.timezone_key}
                        if field.timezone_key is not None
                        else {}
                    ),
                }
                for field in self.fields
            ],
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "PandasSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported Pandas schema descriptor")
        document = cast(dict[str, object], descriptor)
        if (
            set(document) != {"format", "version", "index_policy", "fields"}
            or type(document["format"]) is not str
            or document["format"] != "pipewhy.pandas-schema"
            or type(document["version"]) is not int
            or document["version"] != 1
            or type(document["index_policy"]) is not str
            or type(document["fields"]) is not list
        ):
            raise ValueError("Unsupported Pandas schema descriptor")
        fields = []
        for candidate in cast(list[object], document["fields"]):
            if type(candidate) is not dict or any(
                type(key) is not str for key in candidate
            ):
                raise ValueError("Unsupported Pandas field descriptor")
            field = cast(dict[str, object], candidate)
            categorical = field.get("dtype") == "category-string"
            zoned = field.get("dtype") == "datetime-us-zoneinfo"
            expected = (
                {"id", "name", "dtype", "nullable"}
                | ({"categories", "ordered"} if categorical else set())
                | ({"timezone_key"} if zoned else set())
            )
            if set(field) != expected or (
                categorical and type(field["categories"]) is not list
            ):
                raise ValueError("Unsupported Pandas field descriptor")
            fields.append(
                PandasField(
                    cast(int, field["id"]),
                    cast(str, field["name"]),
                    cast(str, field["dtype"]),
                    cast(bool, field["nullable"]),
                    (
                        tuple(cast(list[str], field["categories"]))
                        if categorical
                        else None
                    ),
                    cast(bool, field["ordered"]) if categorical else None,
                    cast(str, field["timezone_key"]) if zoned else None,
                )
            )
        return cls(tuple(fields), document["index_policy"])


@dataclass(frozen=True)
class PandasSeriesSchema:
    field: PandasField
    index_policy: str = "exclude-v1"

    def __post_init__(self) -> None:
        if type(self.field) is not PandasField:
            raise ValueError("Pandas Series schema requires an explicit field")
        if type(self.index_policy) is not str or self.index_policy != "exclude-v1":
            raise ValueError("Unsupported pandas Series index policy")

    @property
    def fields(self) -> tuple[PandasField, ...]:
        return (self.field,)

    @property
    def descriptor(self) -> dict[str, object]:
        frame_schema = PandasSchema(self.fields, self.index_policy).descriptor
        return {**frame_schema, "format": "pipewhy.pandas-series-schema"}

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "PandasSeriesSchema":
        if (
            type(descriptor) is not dict
            or type(descriptor.get("format")) is not str
            or descriptor.get("format") != "pipewhy.pandas-series-schema"
        ):
            raise ValueError("Unsupported pandas Series schema descriptor")
        data = dict(descriptor)
        data["format"] = "pipewhy.pandas-schema"
        parsed = PandasSchema.from_descriptor(data)
        if len(parsed.fields) != 1:
            raise ValueError("Pandas Series schema requires exactly one field")
        return cls(parsed.fields[0], parsed.index_policy)


@dataclass(frozen=True)
class PandasLimits:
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
            raise ValueError("Pandas limits must be positive signed 64-bit integers")
