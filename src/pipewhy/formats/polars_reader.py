"""Stage a bounded polars DataFrame under a verified content identity."""

from array import array
from dataclasses import dataclass
from hashlib import sha256
from struct import pack
from typing import TYPE_CHECKING

from pipewhy.formats.polars_schema import PolarsLimits, PolarsSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

if TYPE_CHECKING:
    import polars as pl


class PolarsReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class _Observation:
    version: str
    batches: tuple[RecordBatch, ...]


def _observe(
    frame: "pl.DataFrame",
    schema: PolarsSchema,
    limits: PolarsLimits,
    profile: Profile,
    *,
    retain: bool,
) -> _Observation:
    try:
        import polars as pl
    except ImportError:
        raise PolarsReadError("POLARS_CAPABILITY_UNAVAILABLE") from None
    if type(frame) is not pl.DataFrame:
        raise TypeError("Polars reader requires an exact polars DataFrame")
    if len(frame.columns) > limits.columns or len(frame) > limits.rows:
        raise PolarsReadError("POLARS_SOURCE_LIMIT")
    names = list(frame.columns)
    if any(type(name) is not str for name in names) or len(set(names)) != len(names):
        raise PolarsReadError("POLARS_INVALID_COLUMNS")
    if names != [field.name for field in schema.fields]:
        raise PolarsReadError("POLARS_SCHEMA_MISMATCH")
    columns = []
    for field in schema.fields:
        series = frame[field.name]
        dtype = series.dtype
        valid = dtype == (pl.Int64 if field.dtype == "int64" else pl.String)
        if not valid:
            raise PolarsReadError("POLARS_DTYPE_UNSUPPORTED")
        columns.append(series)
    rows = len(frame)
    digest = sha256(
        b"pipewhy.polars-source.v1\0"
        + bytes.fromhex(schema.identity)
        + pack(">Q", rows)
    )
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    batches = []
    staged = 0
    try:
        for position in range(rows):
            values = []
            for field, column in zip(schema.fields, columns, strict=True):
                value = column[position]
                if value is None:
                    if not field.nullable:
                        raise PolarsReadError("POLARS_NULL_NOT_ALLOWED")
                    scalar = None
                elif field.dtype == "int64":
                    if type(value) is not int:
                        raise PolarsReadError("POLARS_VALUE_INVALID")
                    scalar = int(value)
                else:
                    if type(value) is not str:
                        raise PolarsReadError("POLARS_VALUE_INVALID")
                    if len(value) > limits.field_bytes:
                        raise PolarsReadError("POLARS_FIELD_LIMIT")
                    try:
                        encoded_length = len(value.encode("utf-8"))
                    except UnicodeEncodeError:
                        raise PolarsReadError("POLARS_VALUE_INVALID") from None
                    if encoded_length > limits.field_bytes:
                        raise PolarsReadError("POLARS_FIELD_LIMIT")
                    scalar = value
                values.append((field.field_id, scalar))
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
                raise PolarsReadError("POLARS_STAGING_LIMIT")
            if len(encoded.words) > limits.batch_words:
                raise PolarsReadError("POLARS_RECORD_WORD_LIMIT")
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
    except IndexError, KeyError:
        raise PolarsReadError("POLARS_SOURCE_CHANGED") from None
    if len(frame) != rows or list(frame.columns) != names:
        raise PolarsReadError("POLARS_SOURCE_CHANGED")
    return _Observation(digest.hexdigest(), tuple(batches))


def polars_source_version(
    frame: "pl.DataFrame", *, schema: PolarsSchema, limits: PolarsLimits
) -> str:
    if type(schema) is not PolarsSchema or type(limits) is not PolarsLimits:
        raise TypeError("Polars reader requires explicit schema and limits")
    first = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    second = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PolarsReadError("POLARS_SOURCE_CHANGED")
    return first.version


def read_polars_batches(
    frame: "pl.DataFrame",
    *,
    sha256_hex: str,
    schema: PolarsSchema,
    limits: PolarsLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if type(schema) is not PolarsSchema or type(limits) is not PolarsLimits:
        raise TypeError("Polars reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("Polars source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(frame, schema, limits, selected, retain=True)
    if first.version != sha256_hex:
        raise PolarsReadError("POLARS_SOURCE_VERSION_MISMATCH")
    second = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PolarsReadError("POLARS_SOURCE_CHANGED")
    return first.batches
