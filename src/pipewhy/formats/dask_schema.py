"""Explicit schema and budgets for local Dask DataFrame capture."""

from dataclasses import dataclass
from hashlib import sha256
from typing import cast

from pipewhy.formats.pandas_schema import PandasLimits, PandasSchema
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.snapshots.manifest import canonical_json


@dataclass(frozen=True)
class DaskSchema:
    pandas_schema: PandasSchema
    partition_policy: str = "ordered-v1"

    def __post_init__(self) -> None:
        if type(self.pandas_schema) is not PandasSchema:
            raise ValueError("Dask schema requires an explicit pandas schema")
        if any(
            field.dtype not in ("int64", "Int64", "string-python")
            for field in self.pandas_schema.fields
        ):
            raise ValueError("Unsupported Dask field dtype")
        if (
            type(self.partition_policy) is not str
            or self.partition_policy != "ordered-v1"
        ):
            raise ValueError("Unsupported Dask partition policy")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.dask-schema",
            "version": 1,
            "partition_policy": self.partition_policy,
            "pandas_schema": self.pandas_schema.descriptor,
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "DaskSchema":
        if type(descriptor) is not dict or set(descriptor) != {
            "format",
            "version",
            "partition_policy",
            "pandas_schema",
        }:
            raise ValueError("Unsupported Dask schema descriptor")
        data = cast(dict[str, object], descriptor)
        if (
            data["format"] != "pipewhy.dask-schema"
            or type(data["version"]) is not int
            or data["version"] != 1
        ):
            raise ValueError("Unsupported Dask schema descriptor")
        return cls(
            PandasSchema.from_descriptor(data["pandas_schema"]),
            cast(str, data["partition_policy"]),
        )


@dataclass(frozen=True)
class DaskLimits:
    pandas: PandasLimits
    graph_bytes: int
    partitions: int

    def __post_init__(self) -> None:
        if type(self.pandas) is not PandasLimits:
            raise ValueError("Dask requires explicit pandas limits")
        if any(
            type(value) is not int or not 1 <= value <= 2**63 - 1
            for value in (self.graph_bytes, self.partitions)
        ):
            raise ValueError("Dask limits must be positive signed 64-bit integers")


@dataclass(frozen=True)
class DaskArraySchema:
    numpy_schema: NumpySchema
    chunk_policy: str = "row-chunks-v1"

    def __post_init__(self) -> None:
        if type(self.numpy_schema) is not NumpySchema:
            raise ValueError("Dask Array requires an explicit NumPy schema")
        if type(self.chunk_policy) is not str or self.chunk_policy != "row-chunks-v1":
            raise ValueError("Unsupported Dask Array chunk policy")

    @property
    def descriptor(self) -> dict[str, object]:
        return {
            "format": "pipewhy.dask-array-schema",
            "version": 1,
            "chunk_policy": self.chunk_policy,
            "numpy_schema": self.numpy_schema.descriptor,
        }

    @property
    def identity(self) -> str:
        return sha256(canonical_json(self.descriptor)).hexdigest()

    @classmethod
    def from_descriptor(cls, descriptor: object) -> "DaskArraySchema":
        if type(descriptor) is not dict or set(descriptor) != {
            "format",
            "version",
            "chunk_policy",
            "numpy_schema",
        }:
            raise ValueError("Unsupported Dask Array schema descriptor")
        data = cast(dict[str, object], descriptor)
        if (
            data["format"] != "pipewhy.dask-array-schema"
            or type(data["version"]) is not int
            or data["version"] != 1
        ):
            raise ValueError("Unsupported Dask Array schema descriptor")
        return cls(
            NumpySchema.from_descriptor(data["numpy_schema"]),
            cast(str, data["chunk_policy"]),
        )


@dataclass(frozen=True)
class DaskArrayLimits:
    numpy: NumpyLimits
    graph_bytes: int
    chunks: int

    def __post_init__(self) -> None:
        if type(self.numpy) is not NumpyLimits:
            raise ValueError("Dask Array requires explicit NumPy limits")
        if any(
            type(value) is not int or not 1 <= value <= 2**63 - 1
            for value in (self.graph_bytes, self.chunks)
        ):
            raise ValueError(
                "Dask Array limits must be positive signed 64-bit integers"
            )
