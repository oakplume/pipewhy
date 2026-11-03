"""Stage a bounded pandas DataFrame under a verified content identity."""

from array import array
from dataclasses import dataclass
from datetime import timezone
from hashlib import sha256
from struct import pack
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from pipewhy.formats.pandas_schema import PandasLimits, PandasSchema, PandasSeriesSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

if TYPE_CHECKING:
    import pandas as pd


class PandasReadError(ValueError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class _Observation:
    version: str
    batches: tuple[RecordBatch, ...]


def _observe(
    frame: "pd.DataFrame",
    schema: PandasSchema | PandasSeriesSchema,
    limits: PandasLimits,
    profile: Profile,
    *,
    retain: bool,
) -> _Observation:
    try:
        import numpy as np
        import pandas as pd
    except ImportError:
        raise PandasReadError("PANDAS_CAPABILITY_UNAVAILABLE") from None
    if type(frame) is not pd.DataFrame:
        raise TypeError("Pandas reader requires an exact pandas DataFrame")
    if len(frame.columns) > limits.columns or len(frame) > limits.rows:
        raise PandasReadError("PANDAS_SOURCE_LIMIT")
    names = list(frame.columns)
    if any(type(name) is not str for name in names) or len(set(names)) != len(names):
        raise PandasReadError("PANDAS_INVALID_COLUMNS")
    if names != [field.name for field in schema.fields]:
        raise PandasReadError("PANDAS_SCHEMA_MISMATCH")
    metadata_bytes = 0
    for field in schema.fields:
        if field.timezone_key is not None:
            timezone_bytes = len(field.timezone_key.encode("utf-8"))
            if timezone_bytes > limits.field_bytes:
                raise PandasReadError("PANDAS_FIELD_LIMIT")
            metadata_bytes += timezone_bytes
            if metadata_bytes > limits.staged_bytes:
                raise PandasReadError("PANDAS_STAGING_LIMIT")
        if field.categories is not None:
            for category in field.categories:
                if (
                    len(category) > limits.field_bytes
                    or len(category.encode("utf-8")) > limits.field_bytes
                ):
                    raise PandasReadError("PANDAS_FIELD_LIMIT")
                metadata_bytes += 8 + len(category.encode("utf-8"))
                if metadata_bytes > limits.staged_bytes:
                    raise PandasReadError("PANDAS_STAGING_LIMIT")
    columns = []
    boolean_storage = []
    for field in schema.fields:
        series = frame[field.name]
        dtype = series.dtype
        native_types = {
            "int64": "int64",
            "uint64": "uint64",
            "float64": "float64",
            "bool": "bool",
        }
        extension_types = {
            "Int64": pd.Int64Dtype,
            "UInt64": pd.UInt64Dtype,
            "Float64": pd.Float64Dtype,
            "boolean": pd.BooleanDtype,
        }
        if field.dtype in native_types:
            expected_dtype = np.dtype(native_types[field.dtype])
            valid = (
                type(dtype) is type(expected_dtype)
                and dtype == expected_dtype
                and dtype.metadata is None
            )
        elif field.dtype in extension_types:
            valid = type(dtype) is extension_types[field.dtype]
        elif field.dtype == "category-string":
            category_dtype = (
                dtype.categories.dtype if type(dtype) is pd.CategoricalDtype else None
            )
            valid = (
                type(dtype) is pd.CategoricalDtype
                and type(category_dtype) is pd.StringDtype
                and category_dtype.storage == "python"
                and category_dtype.na_value is pd.NA
                and tuple(dtype.categories) == field.categories
                and dtype.ordered is field.ordered
            )
        elif field.dtype == "datetime-us-zoneinfo":
            valid = (
                type(dtype) is pd.DatetimeTZDtype
                and dtype.unit == "us"
                and type(dtype.tz) is ZoneInfo
                and dtype.tz.key == field.timezone_key
            )
        elif field.dtype == "datetime-us-utc":
            valid = (
                type(dtype) is pd.DatetimeTZDtype
                and dtype.unit == "us"
                and dtype.tz is timezone.utc
            )
        else:
            valid = (
                type(dtype) is pd.StringDtype
                and dtype.storage == "python"
                and dtype.na_value is pd.NA
            )
        if not valid:
            raise PandasReadError("PANDAS_DTYPE_UNSUPPORTED")
        column = series.array
        columns.append(column)
        if field.dtype in ("bool", "boolean"):
            metadata_bytes += len(frame)
            if metadata_bytes > limits.staged_bytes:
                raise PandasReadError("PANDAS_STAGING_LIMIT")
            boolean_storage.append(
                column.to_numpy(dtype=np.bool_, na_value=False, copy=False).view(
                    np.uint8
                )
            )
        else:
            boolean_storage.append(None)
    rows = len(frame)
    digest = sha256(
        b"pipewhy.pandas-source.v1\0"
        + bytes.fromhex(schema.identity)
        + pack(">Q", rows)
    )
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    batches = []
    staged = metadata_bytes
    try:
        for position in range(rows):
            values = []
            for field, column, boolean_bytes in zip(
                schema.fields, columns, boolean_storage, strict=True
            ):
                value = column[position]
                if boolean_bytes is not None and int(boolean_bytes[position]) not in (
                    0,
                    1,
                ):
                    raise PandasReadError("PANDAS_VALUE_INVALID")
                if (
                    field.dtype == "category-string"
                    and int(column.codes[position]) == -1
                ):
                    if not field.nullable:
                        raise PandasReadError("PANDAS_NULL_NOT_ALLOWED")
                    scalar = None
                elif value is pd.NA or (
                    field.dtype in ("datetime-us-utc", "datetime-us-zoneinfo")
                    and value is pd.NaT
                ):
                    if not field.nullable:
                        raise PandasReadError("PANDAS_NULL_NOT_ALLOWED")
                    scalar = None
                elif field.dtype == "category-string":
                    code = int(column.codes[position])
                    if (
                        field.categories is None
                        or code < 0
                        or code >= len(field.categories)
                        or type(value) is not str
                        or value != field.categories[code]
                    ):
                        raise PandasReadError("PANDAS_VALUE_INVALID")
                    scalar = value
                elif field.dtype in ("datetime-us-utc", "datetime-us-zoneinfo"):
                    valid_zone = (
                        (
                            value.tzinfo is timezone.utc
                            if field.dtype == "datetime-us-utc"
                            else type(value.tzinfo) is ZoneInfo
                            and value.tzinfo.key == field.timezone_key
                        )
                        if type(value) is pd.Timestamp
                        else False
                    )
                    if not valid_zone:
                        raise PandasReadError("PANDAS_VALUE_INVALID")
                    try:
                        scalar = value.to_pydatetime()
                    except OverflowError, ValueError:
                        raise PandasReadError("PANDAS_VALUE_INVALID") from None
                elif field.dtype in (
                    "int64",
                    "Int64",
                    "uint64",
                    "UInt64",
                    "float64",
                    "Float64",
                    "bool",
                    "boolean",
                ):
                    scalar_types = {
                        "int64": np.int64,
                        "Int64": np.int64,
                        "uint64": np.uint64,
                        "UInt64": np.uint64,
                        "float64": np.float64,
                        "Float64": np.float64,
                        "bool": np.bool_,
                        "boolean": np.bool_,
                    }
                    if type(value) is not scalar_types[field.dtype]:
                        raise PandasReadError("PANDAS_VALUE_INVALID")
                    if field.dtype in ("bool", "boolean"):
                        scalar = bool(value)
                    elif field.dtype in ("float64", "Float64"):
                        scalar = float(value)
                    else:
                        scalar = int(value)
                else:
                    if type(value) is not str:
                        raise PandasReadError("PANDAS_VALUE_INVALID")
                    if len(value) > limits.field_bytes:
                        raise PandasReadError("PANDAS_FIELD_LIMIT")
                    try:
                        encoded_length = len(value.encode("utf-8"))
                    except UnicodeEncodeError:
                        raise PandasReadError("PANDAS_VALUE_INVALID") from None
                    if encoded_length > limits.field_bytes:
                        raise PandasReadError("PANDAS_FIELD_LIMIT")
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
                raise PandasReadError("PANDAS_STAGING_LIMIT")
            if len(encoded.words) > limits.batch_words:
                raise PandasReadError("PANDAS_RECORD_WORD_LIMIT")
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
        raise PandasReadError("PANDAS_SOURCE_CHANGED") from None
    if len(frame) != rows or list(frame.columns) != names:
        raise PandasReadError("PANDAS_SOURCE_CHANGED")
    return _Observation(digest.hexdigest(), tuple(batches))


def pandas_source_version(
    frame: "pd.DataFrame", *, schema: PandasSchema, limits: PandasLimits
) -> str:
    if type(schema) is not PandasSchema or type(limits) is not PandasLimits:
        raise TypeError("Pandas reader requires explicit schema and limits")
    first = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    second = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PandasReadError("PANDAS_SOURCE_CHANGED")
    return first.version


def read_pandas_batches(
    frame: "pd.DataFrame",
    *,
    sha256_hex: str,
    schema: PandasSchema,
    limits: PandasLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if type(schema) is not PandasSchema or type(limits) is not PandasLimits:
        raise TypeError("Pandas reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("Pandas source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe(frame, schema, limits, selected, retain=True)
    if first.version != sha256_hex:
        raise PandasReadError("PANDAS_SOURCE_VERSION_MISMATCH")
    second = _observe(frame, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PandasReadError("PANDAS_SOURCE_CHANGED")
    return first.batches


def _observe_series(
    series: "pd.Series",
    schema: PandasSeriesSchema,
    limits: PandasLimits,
    profile: Profile,
    *,
    retain: bool,
) -> _Observation:
    try:
        import pandas as pd
    except ImportError:
        raise PandasReadError("PANDAS_CAPABILITY_UNAVAILABLE") from None
    if type(series) is not pd.Series:
        raise TypeError("Pandas Series reader requires an exact pandas Series")
    if type(series.name) is not str or series.name != schema.field.name:
        raise PandasReadError("PANDAS_SCHEMA_MISMATCH")
    return _observe(series.to_frame(), schema, limits, profile, retain=retain)


def pandas_series_source_version(
    series: "pd.Series", *, schema: PandasSeriesSchema, limits: PandasLimits
) -> str:
    if type(schema) is not PandasSeriesSchema or type(limits) is not PandasLimits:
        raise TypeError("Pandas Series reader requires explicit schema and limits")
    first = _observe_series(series, schema, limits, Profile.STRICT, retain=False)
    second = _observe_series(series, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PandasReadError("PANDAS_SOURCE_CHANGED")
    return first.version


def read_pandas_series_batches(
    series: "pd.Series",
    *,
    sha256_hex: str,
    schema: PandasSeriesSchema,
    limits: PandasLimits,
    profile: Profile | str = Profile.STRICT,
) -> tuple[RecordBatch, ...]:
    if type(schema) is not PandasSeriesSchema or type(limits) is not PandasLimits:
        raise TypeError("Pandas Series reader requires explicit schema and limits")
    if (
        type(sha256_hex) is not str
        or len(sha256_hex) != 64
        or any(character not in "0123456789abcdef" for character in sha256_hex)
    ):
        raise ValueError("Pandas source version must be a lowercase SHA-256 digest")
    selected = Profile(profile)
    first = _observe_series(series, schema, limits, selected, retain=True)
    if first.version != sha256_hex:
        raise PandasReadError("PANDAS_SOURCE_VERSION_MISMATCH")
    second = _observe_series(series, schema, limits, Profile.STRICT, retain=False)
    if first.version != second.version:
        raise PandasReadError("PANDAS_SOURCE_CHANGED")
    return first.batches
