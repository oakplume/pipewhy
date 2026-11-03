from array import array
from io import BytesIO

import pytest

from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    FrameWriter,
    read_complete_frames,
)
from pipewhy.formats.orc_schema import OrcLimits
from pipewhy.formats.xml_schema import XmlField, XmlLimits, XmlName, XmlSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    return XmlSchema(
        XmlName("urn:test", "root"),
        XmlName("urn:test", "row"),
        (
            XmlField(1, XmlName("", "id"), "attribute", "int64"),
            XmlField(2, XmlName("urn:test", "label"), "element", "text", False),
        ),
    )


def frame(values):
    encoded = encode_record(values)
    batch = RecordBatch(
        Profile.STRICT.identity,
        encoded.words,
        array("Q", [0]),
        array("Q", [len(encoded.words)]),
    )
    data = BytesIO()
    writer = FrameWriter(
        data, FrameLimits(4000, 10000), schema=schema(), profile=Profile.STRICT
    )
    writer.write_batch(batch)
    writer.finish()
    return data.getvalue()


def unpack(data, **kwargs):
    return read_complete_frames(
        BytesIO(data),
        schema=schema(),
        limits=kwargs.get("limits", XmlLimits(*([10000] * 9))),
        frame_limits=FrameLimits(4000, 10000),
    )


@pytest.mark.parametrize("values", [[(1, 4)], [(1, 4), (2, "")], [(1, -4), (2, "é")]])
def test_optional_xml_fields_remain_distinct(values):
    assert unpack(frame(values))[0].words == encode_record(values).words


@pytest.mark.parametrize(
    "values",
    [
        [(2, "missing required")],
        [(1, 1), (3, "unknown")],
        [(1, 1), (2, None)],
        [(1, "wrong")],
    ],
)
def test_xml_frames_reject_missing_unknown_null_and_wrong_type(values):
    with pytest.raises(FrameError):
        unpack(frame(values))


def test_xml_frames_require_matching_limit_type():
    with pytest.raises(TypeError):
        unpack(frame([(1, 1)]), limits=OrcLimits(*([10000] * 12)))
