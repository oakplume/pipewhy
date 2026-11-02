"""Frame the fixture's row-key/amount fields without decoding normalized scalars."""

from array import array
from collections.abc import Generator, Iterable, Iterator

from pipewhy.adapters.local.source import ReadResult
from pipewhy.normalize.batches import RecordBatch, batch_views
from pipewhy.normalize.records import EncodedRecord


def captured_record_batches(read: ReadResult) -> Generator[RecordBatch]:
    for values in read.batches:
        source = values.columns
        words, offsets, lengths = array("Q"), array("Q"), array("Q")
        for record in range(len(values.record_ids)):
            offsets.append(len(words))
            words.extend((1, 2, 2))
            for index in (2 * record, 2 * record + 1):
                offset = source["payload_offset"][index]
                length = source["payload_length"][index]
                words.extend(
                    (source["field_id"][index], source["type_id"][index], length)
                )
                words.extend(source["payload_words"][offset : offset + length])
            lengths.append(len(words) - offsets[-1])
        yield RecordBatch(read.profile_id, words, offsets, lengths)


def encoded_records(batches: Iterable[RecordBatch]) -> Iterator[EncodedRecord]:
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        for offset, length in zip(offsets, lengths, strict=True):
            yield EncodedRecord(
                batch.profile_id, array("Q", words[offset : offset + length])
            )
