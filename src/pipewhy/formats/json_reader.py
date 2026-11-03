"""Read a size-bounded JSON object or array of flat objects."""

from array import array
from collections.abc import Generator
import json
from pathlib import Path
from typing import BinaryIO

from pipewhy.formats._json_values import (
    JsonValueError,
    NumberToken,
    scalar_value,
    unique_pairs,
)
from pipewhy.formats.json_schema import JsonDocumentLimits, JsonDocumentSchema
from pipewhy.formats.source import SourceError, SourceOpener, open_verified_source
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class JsonDocumentReadError(ValueError):
    def __init__(self, reason: str, records_seen: int, field_id: int | None = None):
        self.reason = reason
        self.records_seen = records_seen
        self.field_id = field_id
        super().__init__(
            f"{reason}; records_seen={records_seen}"
            + (f"; field_id={field_id}" if field_id is not None else "")
        )


def _bounded_document(source: BinaryIO, limit: int) -> bytes:
    parts: list[bytes] = []
    size = 0
    while chunk := source.read(min(65536, limit - size + 1)):
        size += len(chunk)
        if size > limit:
            raise JsonDocumentReadError("JSON_DOCUMENT_LIMIT", 0)
        parts.append(chunk)
    return b"".join(parts)


def _check_structure(text: str) -> None:
    quoted = escaped = False
    stack: list[str] = []
    for char in text:
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char == "[":
            if stack:
                raise JsonDocumentReadError("JSON_NESTED_UNSUPPORTED", 0)
            stack.append(char)
        elif char == "{":
            if stack and stack != ["["]:
                raise JsonDocumentReadError("JSON_NESTED_UNSUPPORTED", 0)
            stack.append(char)
        elif char in "]}" and stack:
            stack.pop()


def iter_json_document_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: JsonDocumentSchema,
    limits: JsonDocumentLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    """Yield provisional batches after bounded parsing; source verification follows."""
    if type(schema) is not JsonDocumentSchema or type(limits) is not JsonDocumentLimits:
        raise TypeError("JSON document reader requires its schema and limits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("JSON document schema exceeds the field-count limit")
    selected = Profile(profile)
    count = 0
    try:
        with open_verified_source(
            path, sha256_hex=sha256_hex, byte_limit=limits.source_bytes
        ) as source:
            raw = _bounded_document(source, limits.document_bytes)
            if raw.startswith(b"\xef\xbb\xbf"):
                raise JsonDocumentReadError("JSON_UNEXPECTED_BOM", 0)
            text = raw.decode("utf-8")
            _check_structure(text)

            def reject_constant(value: str) -> None:
                raise JsonDocumentReadError("JSON_INVALID_VALUE", 0)

            document = json.loads(
                text,
                parse_int=lambda token: NumberToken(token, True),
                parse_float=lambda token: NumberToken(token, False),
                parse_constant=reject_constant,
                object_pairs_hook=lambda pairs: unique_pairs(pairs, limits.field_count),
            )
            if (schema.framing == "object" and type(document) is not dict) or (
                schema.framing == "array" and type(document) is not list
            ):
                raise JsonDocumentReadError("JSON_FRAMING_MISMATCH", 0)
            rows = [document] if schema.framing == "object" else document
            if len(rows) > limits.max_records:
                raise JsonDocumentReadError("JSON_RECORD_COUNT_LIMIT", 0)
            fields = {field.name: field for field in schema.fields}
            words, offsets, lengths = array("Q"), array("Q"), array("Q")
            for row in rows:
                if type(row) is not dict:
                    raise JsonDocumentReadError("JSON_OBJECT_REQUIRED", count)
                if any(len(key.encode("utf-8")) > limits.field_bytes for key in row):
                    raise JsonDocumentReadError("JSON_FIELD_LIMIT", count)
                if any(key not in fields for key in row):
                    raise JsonDocumentReadError("JSON_UNKNOWN_FIELD", count)
                values = []
                for field in schema.fields:
                    if field.name not in row:
                        if field.required:
                            raise JsonDocumentReadError(
                                "JSON_MISSING_FIELD", count, field.field_id
                            )
                        continue
                    values.append(
                        (field.field_id, scalar_value(field, row[field.name], limits))
                    )
                try:
                    encoded = encode_record(values, profile=selected)
                except (TypeError, ValueError, OverflowError) as error:
                    raise JsonDocumentReadError(
                        "JSON_NORMALIZATION_FAILED", count
                    ) from error
                if len(encoded.words) > limits.batch_words:
                    raise JsonDocumentReadError("JSON_RECORD_WORD_LIMIT", count)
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
    except JsonDocumentReadError:
        raise
    except JsonValueError as error:
        raise JsonDocumentReadError(
            "JSON_" + error.reason, count, error.field_id
        ) from None
    except UnicodeDecodeError, UnicodeEncodeError, json.JSONDecodeError:
        raise JsonDocumentReadError("JSON_MALFORMED_INPUT", count) from None
    except OSError:
        raise JsonDocumentReadError("JSON_SOURCE_UNAVAILABLE", count) from None
    except SourceError as error:
        raise JsonDocumentReadError("JSON_" + error.reason, count) from None
