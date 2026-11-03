"""Read explicit-schema CSV records as bounded C2 batches."""

from array import array
from collections.abc import Generator, Iterator
import csv
from datetime import datetime
from decimal import Decimal, InvalidOperation
import math
from pathlib import Path
import re
from typing import BinaryIO

from pipewhy.formats.csv_schema import CsvField, CsvLimits, CsvSchema
from pipewhy.formats.source import SourceError, SourceOpener, open_verified_source
from pipewhy.formats.tsv_schema import TsvSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

_INTEGER = re.compile(r"-?[0-9]+\Z")
_UNSIGNED = re.compile(r"[0-9]+\Z")
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z")
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?(?:Z|(?P<sign>[+-])(?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}))?\Z"
)


class CsvReadError(ValueError):
    """A sanitized CSV failure with the number of records completed so far."""

    def __init__(self, reason: str, records_seen: int, field_id: int | None = None):
        self.reason = reason
        self.records_seen = records_seen
        self.field_id = field_id
        super().__init__(
            f"{reason}; records_seen={records_seen}"
            + (f"; field_id={field_id}" if field_id is not None else "")
        )


class _RecordLines(Iterator[str]):
    def __init__(self, source: BinaryIO, limit: int, encoding: str):
        self.source = source
        self.limit = limit
        self.encoding = encoding
        self.size = 0
        self.first = True

    def __iter__(self) -> Iterator[str]:
        return self

    def __next__(self) -> str:
        raw = self.source.readline(self.limit - self.size + 1)
        if not raw:
            raise StopIteration
        self.size += len(raw)
        if self.size > self.limit:
            raise ValueError("CSV_RECORD_LIMIT")
        if raw.endswith(b"\r"):
            raise ValueError("CSV_UNSUPPORTED_LINE_ENDING")
        if self.first:
            self.first = False
            if raw.startswith(b"\xef\xbb\xbf"):
                if self.encoding != "utf-8-sig":
                    raise ValueError("CSV_UNEXPECTED_BOM")
                raw = raw[3:]
        return raw.decode("utf-8")

    def finish_record(self) -> None:
        self.size = 0


def _decode_field(field: CsvField, value: str, records_seen: int) -> object:
    if value in field.null_markers:
        if not field.nullable:
            raise CsvReadError("CSV_NULL_NOT_ALLOWED", records_seen, field.field_id)
        return None
    kind = field.kind
    if kind == "text":
        return value
    if kind == "boolean":
        if value in ("true", "false"):
            return value == "true"
    elif kind.startswith(("int", "uint")):
        signed = kind.startswith("int")
        if (_INTEGER if signed else _UNSIGNED).fullmatch(value):
            negative = value.startswith("-")
            digits = (value[1:] if negative else value).lstrip("0") or "0"
            if len(digits) <= 20:
                number = int(("-" if negative else "") + digits)
                width = int(kind[3:] if signed else kind[4:])
                lower = -(1 << (width - 1)) if signed else 0
                upper = (1 << (width - int(signed))) - 1
                if lower <= number <= upper:
                    return number
    elif kind in ("decimal", "float64"):
        if _NUMBER.fullmatch(value):
            try:
                number = Decimal(value)
                if number.is_finite():
                    if kind == "decimal":
                        return number
                    converted = float(value)
                    if math.isfinite(converted) and (converted != 0 or number == 0):
                        return converted
            except InvalidOperation, OverflowError, ValueError:
                raise CsvReadError(
                    "CSV_INVALID_VALUE", records_seen, field.field_id
                ) from None
    elif kind == "timestamp":
        match = _TIMESTAMP.fullmatch(value)
        if match is not None:
            sign, hour, minute = match.group("sign", "hour", "minute")
            if sign is None or (
                hour is not None
                and minute is not None
                and int(hour) < 24
                and int(minute) < 60
                and not (sign == "-" and hour == "00" and minute == "00")
            ):
                try:
                    return datetime.fromisoformat(value)
                except ValueError:
                    raise CsvReadError(
                        "CSV_INVALID_VALUE", records_seen, field.field_id
                    ) from None
    raise CsvReadError("CSV_INVALID_VALUE", records_seen, field.field_id)


def csv_field_character_limit() -> int:
    """Return the interpreter's current CSV parser field-size limit."""
    return csv.field_size_limit()


def _iter_delimited_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: CsvSchema | TsvSchema,
    limits: CsvLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    """Yield provisional C2 batches; only full exhaustion verifies the source."""
    if type(schema) not in (CsvSchema, TsvSchema) or type(limits) is not CsvLimits:
        raise TypeError("CSV reader requires a CsvSchema and CsvLimits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("CSV schema exceeds the field-count limit")
    if limits.field_bytes > csv_field_character_limit():
        raise ValueError("CSV field byte limit exceeds the interpreter field limit")
    selected = Profile(profile)
    count = 0
    try:
        with open_verified_source(
            path, sha256_hex=sha256_hex, byte_limit=limits.source_bytes
        ) as source:
            lines = _RecordLines(source, limits.record_bytes, schema.encoding)
            rows = csv.reader(
                lines,
                delimiter="\t" if type(schema) is TsvSchema else ",",
                quotechar='"',
                doublequote=True,
                strict=True,
            )
            header = next(rows, None)
            lines.finish_record()
            if header is not None and len(header) > limits.field_count:
                raise CsvReadError("CSV_FIELD_COUNT_LIMIT", count)
            if not header or len(set(header)) != len(header):
                raise CsvReadError("CSV_INVALID_HEADER", count)
            if any(len(name.encode("utf-8")) > limits.field_bytes for name in header):
                raise CsvReadError("CSV_FIELD_LIMIT", count)
            if header != [field.name for field in schema.fields]:
                raise CsvReadError("CSV_HEADER_MISMATCH", count)
            words, offsets, lengths = array("Q"), array("Q"), array("Q")
            for row in rows:
                lines.finish_record()
                if len(row) > limits.field_count:
                    raise CsvReadError("CSV_FIELD_COUNT_LIMIT", count)
                if not row or len(row) != len(schema.fields):
                    raise CsvReadError("CSV_FIELD_COUNT", count)
                if count >= limits.max_records:
                    raise CsvReadError("CSV_RECORD_COUNT_LIMIT", count)
                values = []
                for field, value in zip(schema.fields, row, strict=True):
                    if len(value.encode("utf-8")) > limits.field_bytes:
                        raise CsvReadError("CSV_FIELD_LIMIT", count, field.field_id)
                    values.append((field.field_id, _decode_field(field, value, count)))
                try:
                    encoded = encode_record(values, profile=selected)
                except (TypeError, ValueError, OverflowError) as error:
                    raise CsvReadError("CSV_NORMALIZATION_FAILED", count) from error
                if len(encoded.words) > limits.batch_words:
                    raise CsvReadError("CSV_RECORD_WORD_LIMIT", count)
                if offsets and (
                    len(offsets) == limits.batch_records
                    or len(words) + len(encoded.words) > limits.batch_words
                ):
                    yield RecordBatch(selected.identity, words, offsets, lengths)
                    words, offsets, lengths = array("Q"), array("Q"), array("Q")
                offsets.append(len(words))
                lengths.append(len(encoded.words))
                words.extend(encoded.words)
                count += 1
            if offsets:
                yield RecordBatch(selected.identity, words, offsets, lengths)
    except CsvReadError:
        raise
    except csv.Error as error:
        reason = (
            "CSV_FIELD_LIMIT"
            if str(error).startswith("field larger than field limit")
            else "CSV_MALFORMED_INPUT"
        )
        raise CsvReadError(reason, count) from None
    except UnicodeDecodeError:
        raise CsvReadError("CSV_MALFORMED_INPUT", count) from None
    except OSError:
        raise CsvReadError("CSV_SOURCE_UNAVAILABLE", count) from None
    except SourceError as error:
        raise CsvReadError("CSV_" + error.reason, count) from None
    except ValueError as error:
        reason = str(error) if str(error).startswith("CSV_") else "CSV_SOURCE_INVALID"
        raise CsvReadError(reason, count) from None


def iter_csv_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: CsvSchema,
    limits: CsvLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    if type(schema) is not CsvSchema:
        raise TypeError("CSV reader requires a CsvSchema and CsvLimits")
    yield from _iter_delimited_batches(
        path, sha256_hex=sha256_hex, schema=schema, limits=limits, profile=profile
    )
