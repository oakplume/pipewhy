"""Explicit TOML configuration; loading it never connects a source."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from os.path import abspath
from types import MappingProxyType
import tomllib

from pipewhy.adapters.enron.cache import METADATA_LIMIT, SOURCE_LIMIT, _positive
from pipewhy.adapters.csv import CsvSource
from pipewhy.adapters.tsv import TsvSource
from pipewhy.adapters.jsonl import JsonlSource
from pipewhy.adapters.json_document import JsonDocumentSource
from pipewhy.adapters.parquet import ParquetSource
from pipewhy.adapters.orc import OrcSource
from pipewhy.adapters.xml import XmlSource
from pipewhy.adapters.avro import AvroSource
from pipewhy.formats import (
    CsvLimits,
    CsvSchema,
    TsvSchema,
    JsonlLimits,
    JsonlSchema,
    JsonDocumentLimits,
    JsonDocumentSchema,
    ParquetLimits,
    OrcLimits,
    XmlLimits,
    XmlSchema,
    XmlWorkerLimits,
    OrcSchema,
    OrcWorkerLimits,
    ParquetSchema,
    ParquetWorkerLimits,
    AvroLimits,
    AvroSchema,
    AvroWorkerLimits,
)


@dataclass(frozen=True)
class SourceConfiguration:
    kind: str
    path: Path
    offline: bool = False
    source_limit: int = SOURCE_LIMIT
    metadata_limit: int = METADATA_LIMIT

    def __post_init__(self):
        if self.kind == "enron":
            if type(self.offline) is not bool:
                raise ValueError("Enron offline must be a boolean")
            _positive(self.source_limit, "Enron compressed source limit")
            _positive(self.metadata_limit, "Enron metadata response limit")


@dataclass(frozen=True)
class Configuration:
    store: Path
    sources: Mapping[
        str,
        SourceConfiguration
        | CsvSource
        | TsvSource
        | JsonlSource
        | JsonDocumentSource
        | ParquetSource
        | OrcSource
        | XmlSource
        | AvroSource,
    ]


def _table(value, fields, label):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError(
            f"Unsupported {label} fields; expected {', '.join(sorted(fields))}"
        )
    return value


def _path(base, value):
    if type(value) is not str or not value:
        raise ValueError("Configuration paths require nonempty strings")
    value.encode("utf-8")
    # Normalize lexically without probing an offline configured source.
    return Path(abspath(base / value))


def load_configuration(path: str | Path) -> Configuration:
    """Resolve paths against the file directory; retain only validated control data."""
    selected = Path(path).resolve()
    with selected.open("rb") as stream:
        document = tomllib.load(stream)
    document = _table(document, ("schema_version", "store", "sources"), "configuration")
    if type(document["schema_version"]) is not int or document["schema_version"] != 1:
        raise ValueError("Unsupported configuration schema_version; expected integer 1")
    store = _table(document["store"], ("path",), "store")
    if type(document["sources"]) is not dict:
        raise ValueError("Configuration sources must be a named table")
    sources = {}
    for name, value in document["sources"].items():
        if type(name) is not str or not name:
            raise ValueError("Configured source names must be nonempty strings")
        if type(value) is dict and value.get("kind") in ("csv", "tsv"):
            format_label = "CSV" if value["kind"] == "csv" else "TSV"
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits"),
                format_label + " source",
            )
            limits = _table(
                source["limits"],
                (
                    "source_bytes",
                    "record_bytes",
                    "field_bytes",
                    "field_count",
                    "batch_records",
                    "batch_words",
                    "max_records",
                ),
                format_label + " limits",
            )
            delimited_limits = CsvLimits(
                limits["source_bytes"],
                limits["record_bytes"],
                limits["field_bytes"],
                limits["field_count"],
                limits["batch_records"],
                limits["batch_words"],
                limits["max_records"],
            )
            source_path = _path(selected.parent, source["path"])
            if source["kind"] == "csv":
                sources[name] = CsvSource(
                    source["source_id"],
                    source_path,
                    CsvSchema.from_descriptor(source["schema"]),
                    delimited_limits,
                )
            else:
                sources[name] = TsvSource(
                    source["source_id"],
                    source_path,
                    TsvSchema.from_descriptor(source["schema"]),
                    delimited_limits,
                )
        elif type(value) is dict and value.get("kind") == "jsonl":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits"),
                "JSON Lines source",
            )
            limits = _table(
                source["limits"],
                (
                    "source_bytes",
                    "line_bytes",
                    "field_bytes",
                    "field_count",
                    "batch_records",
                    "batch_words",
                    "max_records",
                    "number_bytes",
                    "decimal_exponent",
                ),
                "JSON Lines limits",
            )
            sources[name] = JsonlSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                JsonlSchema.from_descriptor(source["schema"]),
                JsonlLimits(
                    limits["source_bytes"],
                    limits["line_bytes"],
                    limits["field_bytes"],
                    limits["field_count"],
                    limits["batch_records"],
                    limits["batch_words"],
                    limits["max_records"],
                    limits["number_bytes"],
                    limits["decimal_exponent"],
                ),
            )
        elif type(value) is dict and value.get("kind") == "json-document":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits"),
                "JSON document source",
            )
            limits = _table(
                source["limits"],
                (
                    "source_bytes",
                    "document_bytes",
                    "field_bytes",
                    "field_count",
                    "batch_records",
                    "batch_words",
                    "max_records",
                    "number_bytes",
                    "decimal_exponent",
                ),
                "JSON document limits",
            )
            sources[name] = JsonDocumentSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                JsonDocumentSchema.from_descriptor(source["schema"]),
                JsonDocumentLimits(
                    limits["source_bytes"],
                    limits["document_bytes"],
                    limits["field_bytes"],
                    limits["field_count"],
                    limits["batch_records"],
                    limits["batch_words"],
                    limits["max_records"],
                    limits["number_bytes"],
                    limits["decimal_exponent"],
                ),
            )
        elif type(value) is dict and value.get("kind") == "parquet":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits", "worker"),
                "Parquet source",
            )
            limit_names = (
                "source_bytes",
                "footer_bytes",
                "thrift_string_bytes",
                "thrift_container_items",
                "field_bytes",
                "field_count",
                "row_groups",
                "batch_records",
                "batch_words",
                "max_records",
            )
            worker_names = ("memory_bytes", "timeout_ms", "frame_bytes", "output_bytes")
            limits = _table(source["limits"], limit_names, "Parquet limits")
            worker = _table(source["worker"], worker_names, "Parquet worker limits")
            sources[name] = ParquetSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                ParquetSchema.from_descriptor(source["schema"]),
                ParquetLimits(*(limits[name] for name in limit_names)),
                ParquetWorkerLimits(*(worker[name] for name in worker_names)),
            )
        elif type(value) is dict and value.get("kind") == "orc":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits", "worker"),
                "ORC source",
            )
            limit_names = (
                "source_bytes",
                "metadata_bytes",
                "footer_decoded_bytes",
                "compression_chunk_bytes",
                "stripe_records",
                "stripe_count",
                "field_bytes",
                "field_count",
                "postscript_bytes",
                "batch_records",
                "batch_words",
                "max_records",
            )
            worker_names = ("memory_bytes", "timeout_ms", "frame_bytes", "output_bytes")
            limits = _table(source["limits"], limit_names, "ORC limits")
            worker = _table(source["worker"], worker_names, "ORC worker limits")
            sources[name] = OrcSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                OrcSchema.from_descriptor(source["schema"]),
                OrcLimits(*(limits[name] for name in limit_names)),
                OrcWorkerLimits(*(worker[name] for name in worker_names)),
            )
        elif type(value) is dict and value.get("kind") == "xml":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits", "worker"),
                "XML source",
            )
            limit_names = (
                "source_bytes",
                "token_bytes",
                "record_bytes",
                "field_bytes",
                "field_count",
                "depth",
                "batch_records",
                "batch_words",
                "max_records",
            )
            worker_names = ("memory_bytes", "timeout_ms", "frame_bytes", "output_bytes")
            limits = _table(source["limits"], limit_names, "XML limits")
            worker = _table(source["worker"], worker_names, "XML worker limits")
            sources[name] = XmlSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                XmlSchema.from_descriptor(source["schema"]),
                XmlLimits(*(limits[name] for name in limit_names)),
                XmlWorkerLimits(*(worker[name] for name in worker_names)),
            )
        elif type(value) is dict and value.get("kind") == "avro":
            source = _table(
                value,
                ("kind", "path", "source_id", "schema", "limits", "worker"),
                "Avro source",
            )
            limit_names = (
                "source_bytes",
                "metadata_bytes",
                "metadata_entries",
                "schema_bytes",
                "schema_depth",
                "field_count",
                "compressed_block_bytes",
                "decompressed_block_bytes",
                "block_records",
                "max_records",
                "field_bytes",
                "batch_records",
                "batch_words",
            )
            worker_names = ("memory_bytes", "timeout_ms", "frame_bytes", "output_bytes")
            limits = _table(source["limits"], limit_names, "Avro limits")
            worker = _table(source["worker"], worker_names, "Avro worker limits")
            sources[name] = AvroSource(
                source["source_id"],
                _path(selected.parent, source["path"]),
                AvroSchema.from_descriptor(source["schema"]),
                AvroLimits(*(limits[name] for name in limit_names)),
                AvroWorkerLimits(*(worker[name] for name in worker_names)),
            )
        elif type(value) is dict and value.get("kind") == "enron":
            required = {"kind", "path"}
            allowed = required | {"offline", "source_limit", "metadata_limit"}
            if not required <= set(value) <= allowed:
                raise ValueError("Unsupported enron source fields")
            sources[name] = SourceConfiguration(
                "enron",
                _path(selected.parent, value["path"]),
                value.get("offline", False),
                value.get("source_limit", SOURCE_LIMIT),
                value.get("metadata_limit", METADATA_LIMIT),
            )
        else:
            source = _table(value, ("kind", "path"), "source")
            if source["kind"] != "local-fixture" or type(source["kind"]) is not str:
                raise ValueError(
                    "Unsupported configured source kind; expected local-fixture, enron, csv, tsv, jsonl, json-document, parquet, orc, xml or avro"
                )
            sources[name] = SourceConfiguration(
                source["kind"], _path(selected.parent, source["path"])
            )
    return Configuration(
        _path(selected.parent, store["path"]), MappingProxyType(sources)
    )
