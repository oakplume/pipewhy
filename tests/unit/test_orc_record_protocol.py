from array import array
from dataclasses import replace
from io import BytesIO

import pytest

from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    FrameWriter,
    read_complete_frames,
)
from pipewhy.formats.orc_schema import OrcField, OrcLimits, OrcSchema
from pipewhy.formats.parquet_schema import ParquetLimits
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("label", [None, "café", "e\u0301"])
def test_orc_frames_bind_schema_and_profile(profile, label):
    schema = OrcSchema((OrcField(1, "id", "int64"), OrcField(2, "label", "text", True)))
    encoded = encode_record([(1, -3), (2, label)], profile=profile)
    batch = RecordBatch(
        profile.identity,
        encoded.words,
        array("Q", [0]),
        array("Q", [len(encoded.words)]),
    )
    output = BytesIO()
    frames = FrameLimits(4000, 10000)
    writer = FrameWriter(output, frames, schema=schema, profile=profile)
    writer.write_batch(batch)
    writer.finish()
    data = output.getvalue()
    result = read_complete_frames(
        BytesIO(data),
        schema=schema,
        limits=OrcLimits(*([10000] * 12)),
        frame_limits=frames,
        profile=profile,
    )
    assert result[0].words == batch.words
    changed = OrcSchema((replace(schema.fields[0], field_id=8), schema.fields[1]))
    with pytest.raises(FrameError, match="identity mismatch"):
        read_complete_frames(
            BytesIO(data),
            schema=changed,
            limits=OrcLimits(*([10000] * 12)),
            frame_limits=frames,
            profile=profile,
        )
    with pytest.raises(TypeError, match="schema and limits"):
        read_complete_frames(
            BytesIO(data),
            schema=schema,
            limits=ParquetLimits(*([10000] * 10)),
            frame_limits=frames,
            profile=profile,
        )
