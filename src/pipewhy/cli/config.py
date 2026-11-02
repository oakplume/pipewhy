"""Explicit TOML configuration; loading it never connects a source."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from os.path import abspath
from types import MappingProxyType
import tomllib

from pipewhy.adapters.enron.cache import METADATA_LIMIT, SOURCE_LIMIT, _positive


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
    sources: Mapping[str, SourceConfiguration]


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
        if type(value) is dict and value.get("kind") == "enron":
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
                    "Unsupported configured source kind; expected local-fixture or enron"
                )
            sources[name] = SourceConfiguration(
                source["kind"], _path(selected.parent, source["path"])
            )
    return Configuration(
        _path(selected.parent, store["path"]), MappingProxyType(sources)
    )
