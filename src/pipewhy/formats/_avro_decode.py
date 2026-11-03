"""Decode validated Avro blocks into provisional normalized batches."""

from array import array
from collections.abc import Generator
from typing import BinaryIO, cast

from pipewhy.formats._avro_container import AvroContainerError, read_blocks
from pipewhy.formats.avro_schema import AvroLimits, AvroSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class AvroDecodeError(ValueError):
    def __init__(self, reason: str, records_seen: int):
        self.reason = reason
        self.records_seen = records_seen
        super().__init__(f"{reason}; records_seen={records_seen}")


def decode_in_worker(
    source: BinaryIO,
    *,
    schema: AvroSchema,
    limits: AvroLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    """Yield provisional batches; the supervisor verifies the complete result."""
    if type(schema) is not AvroSchema or type(limits) is not AvroLimits:
        raise TypeError("Avro decoder requires its schema and limits")
    selected = Profile(profile)
    count = 0
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    try:
        from avro.errors import AvroException
        from avro.io import BinaryDecoder, DatumReader
        from avro.schema import parse
    except ImportError:
        raise AvroDecodeError("AVRO_CAPABILITY_UNAVAILABLE", 0) from None

    class FieldDecoder(BinaryDecoder):
        def read_utf8(self) -> str:
            size = self.read_long()
            if size < 0:
                raise AvroContainerError("AVRO_INPUT_INVALID")
            if size > limits.field_bytes:
                raise AvroContainerError("AVRO_FIELD_LIMIT")
            return self.read(size).decode("utf-8")

    try:
        datum = DatumReader(parse(schema.writer_schema))
        for block_records, block in read_blocks(source, schema=schema, limits=limits):
            decoder = FieldDecoder(block)
            for _ in range(block_records):
                row = datum.read(decoder)
                if type(row) is not dict:
                    raise AvroDecodeError("AVRO_INPUT_INVALID", count)
                record = cast(dict[str, object], row)
                values = [
                    (field.field_id, record[field.name]) for field in schema.fields
                ]
                encoded = encode_record(values, profile=selected)
                if len(encoded.words) > limits.batch_words:
                    raise AvroDecodeError("AVRO_RECORD_WORD_LIMIT", count)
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
            if block.read(1):
                raise AvroDecodeError("AVRO_BLOCK_TRAILING_DATA", count)
        if offsets:
            yield RecordBatch(selected.identity, words, offsets, lengths)
    except AvroDecodeError:
        raise
    except AvroContainerError as error:
        raise AvroDecodeError(error.reason, count) from None
    except (
        AvroException,
        UnicodeError,
        ValueError,
        OverflowError,
        IndexError,
        KeyError,
        TypeError,
    ):
        raise AvroDecodeError("AVRO_INPUT_INVALID", count) from None
