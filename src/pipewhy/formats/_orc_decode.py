"""Decode a restricted ORC file inside a supervised worker."""

from array import array
from collections.abc import Generator
from typing import BinaryIO

from pipewhy.formats._orc_tail import (
    OrcPhysicalTypeError,
    OrcTailError,
    inspect_footer,
    inspect_tail,
)
from pipewhy.formats.orc_schema import OrcLimits, OrcSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class OrcDecodeError(ValueError):
    def __init__(self, reason: str, records_seen: int):
        self.reason = reason
        self.records_seen = records_seen
        super().__init__(f"{reason}; records_seen={records_seen}")


def decode_in_worker(
    source: BinaryIO,
    *,
    schema: OrcSchema,
    limits: OrcLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    if type(schema) is not OrcSchema or type(limits) is not OrcLimits:
        raise TypeError("ORC decoder requires explicit schema and limits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("ORC schema exceeds field-count limit")
    selected = Profile(profile)
    count = 0
    try:
        tail = inspect_tail(
            source,
            source_bytes=limits.source_bytes,
            postscript_bytes=limits.postscript_bytes,
            metadata_bytes=limits.metadata_bytes,
        )
        inspect_footer(
            source,
            tail,
            postscript_bytes=limits.postscript_bytes,
            decoded_bytes=limits.footer_decoded_bytes,
            chunk_bytes=limits.compression_chunk_bytes,
            schema=schema,
        )
    except OrcPhysicalTypeError:
        raise OrcDecodeError("ORC_SCHEMA_MISMATCH", 0) from None
    except OrcTailError:
        raise OrcDecodeError("ORC_INVALID_METADATA", 0) from None
    try:
        import pyarrow as pa
        import pyarrow.orc as orc
    except ImportError:
        raise OrcDecodeError("ORC_CAPABILITY_UNAVAILABLE", 0) from None
    try:
        source.seek(0)
        file = orc.ORCFile(source)
        names = file.schema.names
        if len(names) > limits.field_count or len(set(names)) != len(names):
            raise OrcDecodeError("ORC_INVALID_SCHEMA", count)
        if any(pa.types.is_nested(field.type) for field in file.schema):
            raise OrcDecodeError("ORC_NESTED_UNSUPPORTED", count)
        if file.nstripes > limits.stripe_count or file.nrows > limits.max_records:
            raise OrcDecodeError("ORC_RECORD_COUNT_LIMIT", count)
        expected = [field.name for field in schema.fields]
        for field in schema.fields:
            if field.name not in names:
                raise OrcDecodeError("ORC_MISSING_FIELD", count)
            actual = file.schema.field(names.index(field.name)).type
            if not (
                (field.kind == "int64" and pa.types.is_int64(actual))
                or (field.kind == "text" and pa.types.is_string(actual))
            ):
                raise OrcDecodeError("ORC_SCHEMA_MISMATCH", count)
        words, offsets, lengths = array("Q"), array("Q"), array("Q")
        for index in range(file.nstripes):
            stripe = file.read_stripe(index, columns=expected)
            if len(stripe.schema.names) != len(expected) or set(
                stripe.schema.names
            ) != set(expected):
                raise OrcDecodeError("ORC_SCHEMA_MISMATCH", count)
            if stripe.num_rows > limits.stripe_records:
                raise OrcDecodeError("ORC_STRIPE_RECORD_LIMIT", count)
            for row_index in range(stripe.num_rows):
                if count >= limits.max_records:
                    raise OrcDecodeError("ORC_RECORD_COUNT_LIMIT", count)
                values = []
                for field in schema.fields:
                    column = stripe.schema.get_field_index(field.name)
                    value = stripe.column(column)[row_index].as_py()
                    if value is None and not field.nullable:
                        raise OrcDecodeError("ORC_UNEXPECTED_NULL", count)
                    if (
                        isinstance(value, str)
                        and len(value.encode("utf-8")) > limits.field_bytes
                    ):
                        raise OrcDecodeError("ORC_FIELD_LIMIT", count)
                    values.append((field.field_id, value))
                encoded = encode_record(values, profile=selected)
                if len(encoded.words) > limits.batch_words:
                    raise OrcDecodeError("ORC_RECORD_WORD_LIMIT", count)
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
        if count != file.nrows:
            raise OrcDecodeError("ORC_RECORD_COUNT_MISMATCH", count)
        if offsets:
            yield RecordBatch(selected.identity, words, offsets, lengths)
    except OrcDecodeError:
        raise
    except pa.ArrowException, OSError, EOFError, ValueError, OverflowError:
        raise OrcDecodeError("ORC_INPUT_INVALID", count) from None
