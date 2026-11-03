from array import array
from dataclasses import replace
from io import BytesIO
import json

import pytest

from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    FrameWriter,
    read_complete_frames,
)
from pipewhy.formats.avro_schema import AvroField, AvroLimits, AvroSchema
from pipewhy.formats.parquet_schema import ParquetLimits
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    writer = {
        "type": "record",
        "name": "Order",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "label", "type": ["null", "string"]},
        ],
    }
    return AvroSchema(
        json.dumps(writer),
        (AvroField(1, "id", "long"), AvroField(2, "label", "string", True)),
        ("null", "deflate"),
    )


def limits():
    return AvroLimits(*([10000] * 13))


def frame(row, profile=Profile.STRICT):
    encoded = encode_record(row, profile=profile)
    batch = RecordBatch(
        profile.identity,
        encoded.words,
        array("Q", [0]),
        array("Q", [len(encoded.words)]),
    )
    output = BytesIO()
    writer = FrameWriter(
        output, FrameLimits(4000, 10000), schema=schema(), profile=profile
    )
    writer.write_batch(batch)
    writer.finish()
    return output.getvalue(), batch


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("label", [None, "café", "e\u0301"])
def test_avro_record_frames_are_validated_and_bound_to_identity(profile, label):
    data, expected = frame([(1, -9), (2, label)], profile)
    result = read_complete_frames(
        BytesIO(data),
        schema=schema(),
        limits=limits(),
        frame_limits=FrameLimits(4000, 10000),
        profile=profile,
    )
    assert len(result) == 1
    assert result[0].profile_id == profile.identity
    assert result[0].words == expected.words
    changed = replace(schema(), allow_apache_legacy_deflate=True)
    with pytest.raises(FrameError, match="identity mismatch"):
        read_complete_frames(
            BytesIO(data),
            schema=changed,
            limits=limits(),
            frame_limits=FrameLimits(4000, 10000),
            profile=profile,
        )


def test_avro_frames_reject_incompatible_values_and_mismatched_limit_kind():
    data, _ = frame([(1, "not an integer"), (2, None)])
    with pytest.raises(FrameError, match="integer"):
        read_complete_frames(
            BytesIO(data),
            schema=schema(),
            limits=limits(),
            frame_limits=FrameLimits(4000, 10000),
        )
    parquet_limits = ParquetLimits(*([10000] * 10))
    with pytest.raises(TypeError, match="schema and limits"):
        read_complete_frames(
            BytesIO(data),
            schema=schema(),
            limits=parquet_limits,
            frame_limits=FrameLimits(4000, 10000),
        )
