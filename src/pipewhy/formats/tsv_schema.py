"""Tab-separated schema identity using the shared delimited-field contract."""

from dataclasses import dataclass
from typing import cast

from pipewhy.formats.csv_schema import CsvSchema, _CsvSchemaDescriptor


@dataclass(frozen=True)
class TsvSchema(CsvSchema):
    @property
    def descriptor(self) -> _CsvSchemaDescriptor:
        result = super().descriptor
        result["format"] = "pipewhy.tsv-schema"
        return result

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "TsvSchema":
        if type(descriptor) is not dict or any(
            type(key) is not str for key in descriptor
        ):
            raise ValueError("Unsupported TSV schema descriptor")
        value = cast(dict[str, object], descriptor)
        if (
            type(value.get("format")) is not str
            or value.get("format") != "pipewhy.tsv-schema"
        ):
            raise ValueError("Unsupported TSV schema descriptor")
        csv_descriptor = dict(value)
        csv_descriptor["format"] = "pipewhy.csv-schema"
        csv_schema = CsvSchema.from_descriptor(csv_descriptor)
        return cls(csv_schema.fields, csv_schema.encoding)
