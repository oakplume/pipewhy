"""Parse a narrow XML record shape inside a supervised worker."""

from array import array
from collections.abc import Generator
from typing import BinaryIO, NoReturn
import re
from xml.parsers import expat

from pipewhy.formats.csv_reader import CsvReadError, _decode_field
from pipewhy.formats.csv_schema import CsvField
from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


class XmlDecodeError(ValueError):
    def __init__(self, reason: str, records_seen: int):
        self.reason = reason
        self.records_seen = records_seen
        super().__init__(f"{reason}; records_seen={records_seen}")


def decode_in_worker(
    source: BinaryIO,
    *,
    schema: XmlSchema,
    limits: XmlLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    if type(schema) is not XmlSchema or type(limits) is not XmlLimits:
        raise TypeError("XML decoder requires explicit schema and limits")
    if len(schema.fields) > limits.field_count:
        raise ValueError("XML schema exceeds field-count limit")
    version = re.fullmatch(r"expat_(\d+)\.(\d+)\.(\d+)", expat.EXPAT_VERSION)
    if version is None or tuple(map(int, version.groups())) < (2, 7, 2):
        raise XmlDecodeError("XML_PARSER_UNSUPPORTED", 0)
    selected = Profile(profile)
    parser = expat.ParserCreate("UTF-8", namespace_separator="|")
    parser.SetParamEntityParsing(expat.XML_PARAM_ENTITY_PARSING_NEVER)
    depth = 0
    count = 0
    total = 0
    record_start = None
    record_self_closed = False
    values: dict[int, str] = {}
    active: XmlField | None = None
    text_parts: list[str] = []
    text_bytes = 0
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    ready: list[RecordBatch] = []
    attribute_fields = {
        field.name.expanded: field
        for field in schema.fields
        if field.location == "attribute"
    }
    element_fields = {
        field.name.expanded: field
        for field in schema.fields
        if field.location == "element"
    }

    def fail(reason: str) -> NoReturn:
        raise XmlDecodeError(reason, count)

    def prohibited(*args) -> NoReturn:
        fail("XML_UNSUPPORTED_MARKUP")

    def declaration(version: str, encoding: str | None, standalone: int) -> None:
        if version != "1.0" or (encoding is not None and encoding.upper() != "UTF-8"):
            fail("XML_ENCODING_UNSUPPORTED")

    def start(name: str, attributes: dict[str, str]) -> None:
        nonlocal depth, record_start, record_self_closed, values, active, text_parts, text_bytes
        depth += 1
        if depth > limits.depth:
            fail("XML_DEPTH_LIMIT")
        if depth == 1:
            if name != schema.root.expanded or attributes:
                fail("XML_ROOT_MISMATCH")
        elif depth == 2:
            if name != schema.record.expanded:
                fail("XML_RECORD_MISMATCH")
            if count >= limits.max_records:
                fail("XML_RECORD_COUNT_LIMIT")
            record_start = parser.CurrentByteIndex
            context = parser.GetInputContext()
            if context is None:
                raise XmlDecodeError("XML_INVALID_STRUCTURE", count)
            quote = None
            tag_end = None
            for index, byte in enumerate(context):
                if quote is not None:
                    if byte == quote:
                        quote = None
                elif byte in (34, 39):
                    quote = byte
                elif byte == 62:
                    tag_end = index
                    break
            if tag_end is None:
                raise XmlDecodeError("XML_INVALID_STRUCTURE", count)
            record_self_closed = context[:tag_end].rstrip().endswith(b"/")
            values = {}
            for key, value in attributes.items():
                field = attribute_fields.get(key)
                if field is None:
                    fail("XML_UNKNOWN_FIELD")
                if len(value.encode("utf-8")) > limits.field_bytes:
                    fail("XML_FIELD_LIMIT")
                values[field.field_id] = value
        elif depth == 3:
            field = element_fields.get(name)
            if field is None or attributes:
                fail("XML_UNKNOWN_FIELD")
            if field.field_id in values:
                fail("XML_DUPLICATE_FIELD")
            active = field
            text_parts = []
            text_bytes = 0
        else:
            fail("XML_NESTED_UNSUPPORTED")

    def text(value: str) -> None:
        nonlocal text_bytes
        if active is None:
            if any(character not in " \t\r\n" for character in value):
                fail("XML_MIXED_CONTENT")
            return
        text_bytes += len(value.encode("utf-8"))
        if text_bytes > limits.field_bytes:
            fail("XML_FIELD_LIMIT")
        text_parts.append(value)

    def end(name: str) -> None:
        nonlocal depth, count, active, record_start, words, offsets, lengths
        if depth == 3:
            field = active
            if field is None:
                raise XmlDecodeError("XML_INVALID_STRUCTURE", count)
            if name != field.name.expanded:
                fail("XML_INVALID_STRUCTURE")
            values[field.field_id] = "".join(text_parts)
            active = None
        elif depth == 2:
            if record_start is None:
                raise XmlDecodeError("XML_INVALID_STRUCTURE", count)
            if name != schema.record.expanded:
                fail("XML_INVALID_STRUCTURE")
            context = parser.GetInputContext()
            end_index = parser.CurrentByteIndex
            if not record_self_closed:
                if context is None or not context.startswith(b"</"):
                    raise XmlDecodeError("XML_INVALID_STRUCTURE", count)
                end_tag = context.find(b">")
                if end_tag < 0:
                    fail("XML_INVALID_STRUCTURE")
                end_index += end_tag + 1
            if end_index - record_start > limits.record_bytes:
                fail("XML_RECORD_LIMIT")
            row = []
            for field in schema.fields:
                if field.field_id not in values:
                    if field.required:
                        fail("XML_MISSING_FIELD")
                    continue
                try:
                    row.append(
                        (
                            field.field_id,
                            _decode_field(
                                CsvField(field.field_id, field.name.local, field.kind),
                                values[field.field_id],
                                count,
                            ),
                        )
                    )
                except CsvReadError:
                    fail("XML_INVALID_VALUE")
            encoded = encode_record(row, profile=selected)
            if len(encoded.words) > limits.batch_words:
                fail("XML_RECORD_WORD_LIMIT")
            if offsets and (
                len(offsets) == limits.batch_records
                or len(words) + len(encoded.words) > limits.batch_words
            ):
                ready.append(RecordBatch(selected.identity, words, offsets, lengths))
                words, offsets, lengths = array("Q"), array("Q"), array("Q")
            offsets.append(len(words))
            lengths.append(len(encoded.words))
            words.extend(encoded.words)
            count += 1
            record_start = None
        depth -= 1

    parser.XmlDeclHandler = declaration
    parser.StartDoctypeDeclHandler = prohibited
    parser.EntityDeclHandler = prohibited
    parser.UnparsedEntityDeclHandler = prohibited
    parser.NotationDeclHandler = prohibited
    parser.ExternalEntityRefHandler = prohibited
    parser.ProcessingInstructionHandler = prohibited
    parser.CommentHandler = prohibited
    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.CharacterDataHandler = text
    try:
        while chunk := source.read(min(4096, limits.token_bytes)):
            total += len(chunk)
            if total > limits.source_bytes:
                fail("XML_SOURCE_LIMIT")
            parser.Parse(chunk, False)
            if total - parser.CurrentByteIndex > limits.token_bytes:
                fail("XML_TOKEN_LIMIT")
            if record_start is not None and total - record_start > limits.record_bytes:
                fail("XML_RECORD_LIMIT")
            yield from ready
            ready.clear()
        parser.Parse(b"", True)
        yield from ready
        ready.clear()
        if offsets:
            yield RecordBatch(selected.identity, words, offsets, lengths)
    except expat.ExpatError:
        raise XmlDecodeError("XML_MALFORMED_INPUT", count) from None
