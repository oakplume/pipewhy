"""Read bounded NumPy arrays with verified content identities."""

from array import array
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from struct import pack
from typing import TYPE_CHECKING, cast

from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema, NumpyStructuredSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

if TYPE_CHECKING:
    import numpy as np


class NumpyReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class _Observation:
    version: str
    batches: tuple[RecordBatch, ...]


def _observe(
    source: "np.ndarray",
    schema: NumpySchema | NumpyStructuredSchema,
    limits: NumpyLimits,
    profile: Profile,
    *,
    retain: bool,
) -> _Observation:
    try:
        import numpy as np
    except ImportError:
        raise NumpyReadError("NUMPY_CAPABILITY_UNAVAILABLE") from None
    if type(source) is not np.ndarray:
        raise TypeError("NumPy reader requires an exact ndarray")
    dtype_codes = {"int64": "i8", "uint64": "u8", "float64": "f8", "bool": "?"}

    def expected_type(dtype: str, order: str) -> "np.dtype":
        prefix = "<" if order == "little" else ">" if order == "big" else "|"
        return np.dtype(prefix + dtype_codes[dtype])

    shape = source.shape
    metadata_bytes = 0
    if isinstance(schema, NumpyStructuredSchema):
        if len(schema.fields) > limits.columns or (shape and shape[0] > limits.rows):
            raise NumpyReadError("NUMPY_SOURCE_LIMIT")
        if len(shape) != 1 or source.dtype.names != tuple(
            field.name for field in schema.fields
        ):
            raise NumpyReadError("NUMPY_SCHEMA_MISMATCH")
        if (
            source.dtype.fields is None
            or source.dtype.isalignedstruct
            or source.dtype.metadata is not None
        ):
            raise NumpyReadError("NUMPY_DTYPE_UNSUPPORTED")
        offset = 0
        layout = cast(
            Mapping[str, tuple[np.dtype, int] | tuple[np.dtype, int, object]],
            source.dtype.fields,
        )
        for field in schema.fields:
            entry = layout[field.name]
            field_dtype = expected_type(field.dtype, field.byte_order)
            if (
                len(entry) != 2
                or entry[0] != field_dtype
                or entry[0].metadata is not None
                or entry[1] != offset
            ):
                raise NumpyReadError("NUMPY_DTYPE_UNSUPPORTED")
            offset += field_dtype.itemsize
            metadata_bytes += len(field.name.encode("utf-8")) + 8
            if metadata_bytes > limits.staged_bytes:
                raise NumpyReadError("NUMPY_STAGING_LIMIT")
        if source.dtype.itemsize != offset:
            raise NumpyReadError("NUMPY_DTYPE_UNSUPPORTED")
        rows, columns = shape[0], len(schema.fields)
        boolean_columns = {
            field.name: source[field.name].view(np.uint8)
            for field in schema.fields
            if field.dtype == "bool"
        }
        initial_dtype = source.dtype
    else:
        initial_dtype = expected_type(schema.dtype, schema.byte_order)
        if (
            source.dtype != initial_dtype
            or source.dtype.fields is not None
            or source.dtype.metadata is not None
        ):
            raise NumpyReadError("NUMPY_DTYPE_UNSUPPORTED")
        if len(shape) != schema.dimensions:
            raise NumpyReadError("NUMPY_SCHEMA_MISMATCH")
        rows = shape[0]
        columns = 1 if schema.dimensions == 1 else shape[1]
        if columns != len(schema.field_ids):
            raise NumpyReadError("NUMPY_SCHEMA_MISMATCH")
        boolean_values = source.view(np.uint8) if schema.dtype == "bool" else None
    if rows > limits.rows or columns > limits.columns:
        raise NumpyReadError("NUMPY_SOURCE_LIMIT")
    digest = sha256(
        b"pipewhy.numpy-source.v1\0"
        + bytes.fromhex(schema.identity)
        + pack(">QQ", rows, columns)
    )
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    batches = []
    staged = metadata_bytes
    try:
        for row in range(rows):
            values = []
            if isinstance(schema, NumpyStructuredSchema):
                for field in schema.fields:
                    value = source[row][field.name]
                    if field.dtype == "bool" and int(
                        boolean_columns[field.name][row]
                    ) not in (0, 1):
                        raise NumpyReadError("NUMPY_VALUE_INVALID")
                    convert = (
                        bool
                        if field.dtype == "bool"
                        else float if field.dtype == "float64" else int
                    )
                    values.append((field.field_id, convert(value)))
            else:
                for column, field_id in enumerate(schema.field_ids):
                    value = (
                        source[row] if schema.dimensions == 1 else source[row, column]
                    )
                    if boolean_values is not None:
                        raw = (
                            boolean_values[row]
                            if schema.dimensions == 1
                            else boolean_values[row, column]
                        )
                        if int(raw) not in (0, 1):
                            raise NumpyReadError("NUMPY_VALUE_INVALID")
                    convert = (
                        bool
                        if schema.dtype == "bool"
                        else float if schema.dtype == "float64" else int
                    )
                    values.append((field_id, convert(value)))
            strict = encode_record(values, profile=Profile.STRICT)
            digest.update(pack(">Q", len(strict.words)))
            for word in strict.words:
                digest.update(pack(">Q", word))
            encoded = (
                strict
                if profile is Profile.STRICT
                else encode_record(values, profile=profile)
            )
            staged += 16 + 8 * max(len(strict.words), len(encoded.words))
            if staged > limits.staged_bytes:
                raise NumpyReadError("NUMPY_STAGING_LIMIT")
            if len(encoded.words) > limits.batch_words:
                raise NumpyReadError("NUMPY_RECORD_WORD_LIMIT")
            if retain:
                if offsets and (
                    len(offsets) == limits.batch_records
                    or len(words) + len(encoded.words) > limits.batch_words
                ):
                    batches.append(
                        RecordBatch(profile.identity, words, offsets, lengths)
                    )
                    words, offsets, lengths = array("Q"), array("Q"), array("Q")
                offsets.append(len(words))
                lengths.append(len(encoded.words))
                words.extend(encoded.words)
        if retain and offsets:
            batches.append(RecordBatch(profile.identity, words, offsets, lengths))
    except IndexError:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED") from None
    if source.shape != shape or source.dtype != initial_dtype:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED")
    return _Observation(digest.hexdigest(), tuple(batches))


def numpy_source_version(
    source: "np.ndarray", *, schema: NumpySchema, limits: NumpyLimits
) -> str:
    if type(schema) is not NumpySchema or type(limits) is not NumpyLimits:
        raise TypeError("NumPy reader requires explicit schema and limits")
    first = _observe(source, schema, limits, Profile.STRICT, retain=False)
    second = _observe(source, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED")
    return first.version


def read_numpy_batches(
    source: "np.ndarray",
    *,
    sha256_hex: str,
    schema: NumpySchema,
    limits: NumpyLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if type(schema) is not NumpySchema or type(limits) is not NumpyLimits:
        raise TypeError("NumPy reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("NumPy source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(source, schema, limits, selected, retain=True)
    if first.version != sha256_hex:
        raise NumpyReadError("NUMPY_SOURCE_VERSION_MISMATCH")
    second = _observe(source, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED")
    return first.batches


def numpy_structured_source_version(
    source: "np.ndarray", *, schema: NumpyStructuredSchema, limits: NumpyLimits
) -> str:
    if type(schema) is not NumpyStructuredSchema or type(limits) is not NumpyLimits:
        raise TypeError("Structured NumPy reader requires explicit schema and limits")
    first = _observe(source, schema, limits, Profile.STRICT, retain=False)
    second = _observe(source, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED")
    return first.version


def read_numpy_structured_batches(
    source: "np.ndarray",
    *,
    sha256_hex: str,
    schema: NumpyStructuredSchema,
    limits: NumpyLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if type(schema) is not NumpyStructuredSchema or type(limits) is not NumpyLimits:
        raise TypeError("Structured NumPy reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("NumPy source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(source, schema, limits, selected, retain=True)
    if first.version != sha256_hex:
        raise NumpyReadError("NUMPY_SOURCE_VERSION_MISMATCH")
    second = _observe(source, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise NumpyReadError("NUMPY_SOURCE_CHANGED")
    return first.batches
