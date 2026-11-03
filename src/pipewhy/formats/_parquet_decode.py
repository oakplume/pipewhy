"""Decode a narrow Parquet subset inside an independently limited worker."""

from array import array
from collections.abc import Generator
from typing import BinaryIO

from pipewhy.formats.parquet_schema import ParquetLimits, ParquetSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class ParquetDecodeError(ValueError):
    def __init__(self, reason: str, records_seen: int):
        self.reason = reason
        self.records_seen = records_seen
        super().__init__(f"{reason}; records_seen={records_seen}")


def _footer(source: BinaryIO, limits: ParquetLimits) -> None:
    source.seek(0, 2)
    size = source.tell()
    if size > limits.source_bytes:
        raise ParquetDecodeError("PARQUET_SOURCE_LIMIT", 0)
    if size < 12:
        raise ParquetDecodeError("PARQUET_INVALID_FOOTER", 0)
    source.seek(0)
    if source.read(4) != b"PAR1":
        raise ParquetDecodeError("PARQUET_INVALID_HEADER", 0)
    source.seek(-8, 2)
    trailer = source.read(8)
    if len(trailer) != 8 or trailer[4:] != b"PAR1":
        raise ParquetDecodeError("PARQUET_INVALID_FOOTER", 0)
    footer_size = int.from_bytes(trailer[:4], "little")
    if footer_size > limits.footer_bytes:
        raise ParquetDecodeError("PARQUET_FOOTER_LIMIT", 0)
    if footer_size > size - 12:
        raise ParquetDecodeError("PARQUET_INVALID_FOOTER", 0)
    source.seek(0)


def decode_in_worker(
    source: BinaryIO,
    *,
    schema: ParquetSchema,
    limits: ParquetLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    """Yield provisional records; caller must enforce worker and source limits."""
    if type(schema) is not ParquetSchema or type(limits) is not ParquetLimits:
        raise TypeError("Parquet decoder requires its schema and limits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("Parquet schema exceeds field-count limit")
    selected = Profile(profile)
    count = 0
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise ParquetDecodeError("PARQUET_CAPABILITY_UNAVAILABLE", 0) from None

    try:
        _footer(source, limits)
        file = pq.ParquetFile(
            source,
            memory_map=False,
            pre_buffer=False,
            thrift_string_size_limit=limits.thrift_string_bytes,
            thrift_container_size_limit=limits.thrift_container_items,
            page_checksum_verification=True,
        )
        try:
            arrow_schema = file.schema_arrow
            names = arrow_schema.names
            if len(names) > limits.field_count or len(set(names)) != len(names):
                raise ParquetDecodeError("PARQUET_INVALID_SCHEMA", count)
            if any(pa.types.is_nested(field.type) for field in arrow_schema):
                raise ParquetDecodeError("PARQUET_NESTED_UNSUPPORTED", count)
            if file.metadata.num_row_groups > limits.row_groups:
                raise ParquetDecodeError("PARQUET_ROW_GROUP_LIMIT", count)
            if file.metadata.num_rows > limits.max_records:
                raise ParquetDecodeError("PARQUET_RECORD_COUNT_LIMIT", count)
            if len(file.schema) != len(names):
                raise ParquetDecodeError("PARQUET_INVALID_SCHEMA", count)
            for field in schema.fields:
                if field.name not in names:
                    raise ParquetDecodeError("PARQUET_MISSING_FIELD", count)
                index = names.index(field.name)
                arrow_field = arrow_schema.field(index)
                physical = file.schema.column(index)
                is_int64 = (
                    field.kind == "int64"
                    and pa.types.is_int64(arrow_field.type)
                    and physical.physical_type == "INT64"
                    and str(physical.logical_type)
                    in ("None", "Int(bitWidth=64, isSigned=true)")
                )
                is_text = (
                    field.kind == "text"
                    and pa.types.is_string(arrow_field.type)
                    and physical.physical_type == "BYTE_ARRAY"
                    and str(physical.logical_type) == "String"
                )
                if arrow_field.nullable != field.nullable or not (is_int64 or is_text):
                    raise ParquetDecodeError("PARQUET_SCHEMA_MISMATCH", count)
            words, offsets, lengths = array("Q"), array("Q"), array("Q")
            expected_names = [field.name for field in schema.fields]
            for batch in file.iter_batches(
                batch_size=limits.batch_records,
                columns=expected_names,
                use_threads=False,
            ):
                if batch.schema.names != expected_names:
                    raise ParquetDecodeError("PARQUET_SCHEMA_MISMATCH", count)
                for row in batch.to_pylist():
                    if count >= limits.max_records:
                        raise ParquetDecodeError("PARQUET_RECORD_COUNT_LIMIT", count)
                    values = []
                    for field in schema.fields:
                        value = row[field.name]
                        if value is None and not field.nullable:
                            raise ParquetDecodeError("PARQUET_UNEXPECTED_NULL", count)
                        if (
                            isinstance(value, str)
                            and len(value.encode("utf-8")) > limits.field_bytes
                        ):
                            raise ParquetDecodeError("PARQUET_FIELD_LIMIT", count)
                        values.append((field.field_id, value))
                    encoded = encode_record(values, profile=selected)
                    if len(encoded.words) > limits.batch_words:
                        raise ParquetDecodeError("PARQUET_RECORD_WORD_LIMIT", count)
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
            if count != file.metadata.num_rows:
                raise ParquetDecodeError("PARQUET_RECORD_COUNT_MISMATCH", count)
            if offsets:
                yield RecordBatch(selected.identity, words, offsets, lengths)
        finally:
            file.close()
    except ParquetDecodeError:
        raise
    except pa.ArrowException, OSError, EOFError, ValueError, OverflowError:
        raise ParquetDecodeError("PARQUET_INPUT_INVALID", count) from None
