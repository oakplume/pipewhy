from dataclasses import replace
from io import BytesIO

import pytest

from pipewhy.formats._xml_decode import XmlDecodeError, decode_in_worker
from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlName, XmlSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    return XmlSchema(
        XmlName("urn:x", "root"),
        XmlName("urn:x", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:x", "name"), "element", "text", False),
        ),
    )


def limits():
    return XmlLimits(4096, 512, 512, 128, 8, 3, 1, 1000, 10)


def records(data, *, bounds=None, profile=Profile.STRICT):
    batches = decode_in_worker(
        BytesIO(data), schema=schema(), limits=bounds or limits(), profile=profile
    )
    output = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        output.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return output


@pytest.mark.parametrize("profile", list(Profile))
def test_namespaced_records_keep_missing_empty_and_entities_distinct(profile):
    data = '<p:root xmlns:p="urn:x"><p:row id="1"><p:name>a&amp;b</p:name></p:row><p:row id="2"><p:name/></p:row><p:row id="3"/></p:root>'.encode()
    expected = [[(1, 1), (2, "a&b")], [(1, 2), (2, "")], [(1, 3)]]
    assert records(data, profile=profile) == [
        tuple(encode_record(row, profile=profile).words) for row in expected
    ]


@pytest.mark.parametrize(
    "data,reason",
    [
        (b'<!DOCTYPE root [<!ENTITY x "boom">]><root/>', "XML_UNSUPPORTED_MARKUP"),
        (b'<!DOCTYPE root SYSTEM "file:///private"><root/>', "XML_UNSUPPORTED_MARKUP"),
        (b"<root/>", "XML_ROOT_MISMATCH"),
        (b'<root xmlns="urn:x"><wrong/></root>', "XML_RECORD_MISMATCH"),
        (
            b'<root xmlns="urn:x"><row id="1"><name>x</name><name>y</name></row></root>',
            "XML_DUPLICATE_FIELD",
        ),
        (
            b'<root xmlns="urn:x"><row id="1"><name><x/></name></row></root>',
            "XML_DEPTH_LIMIT",
        ),
        (b'<root xmlns="urn:x"><row id="1">mixed</row></root>', "XML_MIXED_CONTENT"),
        (b'<root xmlns="urn:x"><row id="1" bad="2"/></root>', "XML_UNKNOWN_FIELD"),
        (b'<root xmlns="urn:x"><row/></root>', "XML_MISSING_FIELD"),
        (b'<root xmlns="urn:x"><row id="not-int"/></root>', "XML_INVALID_VALUE"),
        (b'<root xmlns="urn:x"><row id="1"/></root>trailing', "XML_MALFORMED_INPUT"),
        (
            b'<?xml version="1.0" encoding="iso-8859-1"?><root/>',
            "XML_ENCODING_UNSUPPORTED",
        ),
        (b'<root xmlns="urn:x"><!--comment--></root>', "XML_UNSUPPORTED_MARKUP"),
    ],
)
def test_bad_input_is_explicit_and_sanitized(data, reason):
    with pytest.raises(XmlDecodeError, match=reason):
        records(data)


def test_field_record_and_count_limits():
    data = b'<root xmlns="urn:x"><row id="1"><name>long</name></row></root>'
    for bounds, reason in [
        (replace(limits(), field_bytes=3), "XML_FIELD_LIMIT"),
        (replace(limits(), record_bytes=8), "XML_RECORD_LIMIT"),
        (replace(limits(), source_bytes=8), "XML_SOURCE_LIMIT"),
        (replace(limits(), batch_words=1), "XML_RECORD_WORD_LIMIT"),
    ]:
        with pytest.raises(XmlDecodeError, match=reason):
            records(data, bounds=bounds)
    data = b'<root xmlns="urn:x"><row id="1"/><row id="2"/></root>'
    with pytest.raises(XmlDecodeError, match="XML_RECORD_COUNT_LIMIT"):
        records(data, bounds=replace(limits(), max_records=1))


def test_self_closing_record_limit_excludes_parent_closing_tag():
    record = b'<row id="1"/>'
    data = b'<root xmlns="urn:x">' + record + b"</root>"
    assert len(records(data, bounds=replace(limits(), record_bytes=len(record)))) == 1
    with pytest.raises(XmlDecodeError, match="XML_RECORD_LIMIT"):
        records(data, bounds=replace(limits(), record_bytes=len(record) - 1))


def test_parser_bounds_unfinished_tokens_and_expands_predefined_entities():
    data = b'<root xmlns="urn:x"><row id="1"><name>abcdef</name></row></root>'
    with pytest.raises(XmlDecodeError, match="XML_TOKEN_LIMIT"):
        records(data, bounds=replace(limits(), token_bytes=5))


def test_quoted_greater_than_does_not_change_self_closing_record_length():
    text_schema = XmlSchema(
        XmlName("urn:x", "root"),
        XmlName("urn:x", "row"),
        (XmlField(1, XmlName("", "id"), "attribute", "text"),),
    )
    record = b'<row id="a>b"/>'
    data = b'<root xmlns="urn:x">' + record + b"</root>"
    batches = list(
        decode_in_worker(
            BytesIO(data),
            schema=text_schema,
            limits=replace(limits(), record_bytes=len(record)),
        )
    )
    assert len(batches) == 1


def test_rejects_invalid_configuration_and_old_parser(monkeypatch):
    from typing import cast
    from xml.parsers import expat

    with pytest.raises(TypeError):
        list(decode_in_worker(BytesIO(), schema=schema(), limits=cast(XmlLimits, None)))
    with pytest.raises(ValueError, match="field-count"):
        list(
            decode_in_worker(
                BytesIO(), schema=schema(), limits=replace(limits(), field_count=1)
            )
        )
    monkeypatch.setattr(expat, "EXPAT_VERSION", "expat_2.6.0")
    with pytest.raises(XmlDecodeError, match="XML_PARSER_UNSUPPORTED"):
        records(b"<root/>")
    monkeypatch.setattr(expat, "EXPAT_VERSION", "unknown")
    with pytest.raises(XmlDecodeError, match="XML_PARSER_UNSUPPORTED"):
        records(b"<root/>")


def test_empty_document_and_explicit_utf8_declaration():
    assert records(b'<?xml version="1.0" encoding="UTF-8"?><root xmlns="urn:x"/>') == []


@pytest.mark.parametrize(
    "data,reason",
    [
        (b'<root xmlns="urn:x" a="x"/>', "XML_ROOT_MISMATCH"),
        (b'<root xmlns="urn:x"><row id="12345"/></root>', "XML_FIELD_LIMIT"),
        (
            b'<root xmlns="urn:x"><row id="1"><name a="b"/></row></root>',
            "XML_UNKNOWN_FIELD",
        ),
        (
            b'<root xmlns="urn:x"><row id="1"><name><x/></name></row></root>',
            "XML_NESTED_UNSUPPORTED",
        ),
        (b'<?work x?><root xmlns="urn:x"/>', "XML_UNSUPPORTED_MARKUP"),
    ],
)
def test_additional_rejected_structures(data, reason):
    bounds = replace(limits(), field_bytes=4, depth=4)
    with pytest.raises(XmlDecodeError, match=reason):
        records(data, bounds=bounds)


def test_record_bytes_are_checked_across_input_chunks():
    data = (
        b'<root xmlns="urn:x"><row id="1"><name>' + b"a" * 80 + b"</name></row></root>"
    )
    with pytest.raises(XmlDecodeError, match="XML_RECORD_LIMIT"):
        records(data, bounds=replace(limits(), record_bytes=30, token_bytes=32))


@pytest.mark.parametrize("context", [None, b'<row id="1"'])
def test_parser_with_incomplete_input_context_fails_closed(monkeypatch, context):
    from xml.parsers import expat

    original = expat.ParserCreate

    class Proxy:
        def __init__(self, parser):
            object.__setattr__(self, "parser", parser)

        def __getattr__(self, name):
            if name == "GetInputContext":
                return lambda: context
            return getattr(self.parser, name)

        def __setattr__(self, name, value):
            setattr(self.parser, name, value)

    monkeypatch.setattr(
        expat, "ParserCreate", lambda *args, **kwargs: Proxy(original(*args, **kwargs))
    )
    with pytest.raises(XmlDecodeError, match="XML_INVALID_STRUCTURE"):
        records(b'<root xmlns="urn:x"><row id="1"/></root>')


def test_record_limit_counts_the_complete_closing_tag():
    record = b'<row id="1"><name>x</name></row>'
    data = b'<root xmlns="urn:x">' + record + b"</root>"
    assert len(records(data, bounds=replace(limits(), record_bytes=len(record)))) == 1
    with pytest.raises(XmlDecodeError, match="XML_RECORD_LIMIT"):
        records(data, bounds=replace(limits(), record_bytes=len(record) - 1))
