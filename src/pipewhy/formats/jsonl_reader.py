"""Read bounded flat JSON Lines as provisional normalized batches."""

from array import array
from collections.abc import Generator
import json
from pathlib import Path

from pipewhy.formats._json_values import (
    JsonValueError,
    NumberToken,
    scalar_value,
    unique_pairs,
)
from pipewhy.formats.jsonl_schema import JsonlLimits, JsonlSchema
from pipewhy.formats.source import SourceError, SourceOpener, open_verified_source
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class JsonlReadError(ValueError):
    def __init__(self, reason: str, records_seen: int, field_id: int | None = None):
        self.reason = reason
        self.records_seen = records_seen
        self.field_id = field_id
        super().__init__(
            f"{reason}; records_seen={records_seen}"
            + (f"; field_id={field_id}" if field_id is not None else "")
        )


def _flat_object(text: str, count: int) -> None:
    quoted = escaped = False
    depth = 0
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
        elif char in "[{":
            depth += 1
            if char == "[" or depth > 1:
                raise JsonlReadError("JSONL_NESTED_UNSUPPORTED", count)
        elif char in "]}":
            depth -= 1


def iter_jsonl_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: JsonlSchema,
    limits: JsonlLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    """Yield provisional batches; full exhaustion verifies the source."""
    if type(schema) is not JsonlSchema or type(limits) is not JsonlLimits:
        raise TypeError("JSON Lines reader requires a JsonlSchema and JsonlLimits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("JSON Lines schema exceeds the field-count limit")
    selected = Profile(profile)
    count = 0
    try:
        with open_verified_source(
            path, sha256_hex=sha256_hex, byte_limit=limits.source_bytes
        ) as source:
            words, offsets, lengths = array("Q"), array("Q"), array("Q")
            fields = {field.name: field for field in schema.fields}
            while raw := source.readline(limits.line_bytes + 1):
                if len(raw) > limits.line_bytes:
                    raise JsonlReadError("JSONL_LINE_LIMIT", count)
                if count >= limits.max_records:
                    raise JsonlReadError("JSONL_RECORD_COUNT_LIMIT", count)
                if count == 0 and raw.startswith(b"\xef\xbb\xbf"):
                    raise JsonlReadError("JSONL_UNEXPECTED_BOM", count)
                text = raw.decode("utf-8")
                _flat_object(text, count)

                def reject_constant(value: str) -> None:
                    raise JsonlReadError("JSONL_INVALID_VALUE", count)

                parsed = json.loads(
                    text,
                    parse_int=lambda s: NumberToken(s, True),
                    parse_float=lambda s: NumberToken(s, False),
                    parse_constant=reject_constant,
                    object_pairs_hook=lambda pairs: unique_pairs(
                        pairs, limits.field_count
                    ),
                )
                if type(parsed) is not dict:
                    raise JsonlReadError("JSONL_OBJECT_REQUIRED", count)
                if any(len(key.encode("utf-8")) > limits.field_bytes for key in parsed):
                    raise JsonlReadError("JSONL_FIELD_LIMIT", count)
                if any(key not in fields for key in parsed):
                    raise JsonlReadError("JSONL_UNKNOWN_FIELD", count)
                values = []
                for field in schema.fields:
                    if field.name not in parsed:
                        if field.required:
                            raise JsonlReadError(
                                "JSONL_MISSING_FIELD", count, field.field_id
                            )
                        continue
                    values.append(
                        (
                            field.field_id,
                            scalar_value(field, parsed[field.name], limits),
                        )
                    )
                try:
                    encoded = encode_record(values, profile=selected)
                except (TypeError, ValueError, OverflowError) as error:
                    raise JsonlReadError("JSONL_NORMALIZATION_FAILED", count) from error
                if len(encoded.words) > limits.batch_words:
                    raise JsonlReadError("JSONL_RECORD_WORD_LIMIT", count)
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
    except JsonlReadError:
        raise
    except JsonValueError as error:
        raise JsonlReadError("JSONL_" + error.reason, count, error.field_id) from None
    except UnicodeDecodeError, UnicodeEncodeError, json.JSONDecodeError:
        raise JsonlReadError("JSONL_MALFORMED_INPUT", count) from None
    except OSError:
        raise JsonlReadError("JSONL_SOURCE_UNAVAILABLE", count) from None
    except SourceError as error:
        raise JsonlReadError("JSONL_" + error.reason, count) from None
