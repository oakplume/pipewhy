from array import array
from io import BytesIO

import pytest

from pipewhy.formats._record_protocol import (
    FrameError,
    FrameLimits,
    FrameWriter,
    read_complete_frames,
)
from pipewhy.formats.pandas_schema import PandasField, PandasLimits, PandasSchema
from pipewhy.formats.numpy_schema import NumpyLimits, NumpySchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def framed(schema, values, profile=Profile.STRICT):
    encoded = encode_record(values, profile=profile)
    batch = RecordBatch(
        profile.identity,
        encoded.words,
        array("Q", [0]),
        array("Q", [len(encoded.words)]),
    )
    output = BytesIO()
    writer = FrameWriter(
        output, FrameLimits(4000, 10000), schema=schema, profile=profile
    )
    writer.write_batch(batch)
    writer.finish()
    return output.getvalue()


@pytest.mark.parametrize("profile", list(Profile))
def test_pandas_frames_validate_values_and_profile(profile):
    schema = PandasSchema(
        (
            PandasField(1, "id", "Int64", True),
            PandasField(2, "name", "string-python", True),
        )
    )
    limits = PandasLimits(10, 2, 100, 10000, 10, 1000)
    data = framed(schema, [(1, -2), (2, "e\u0301")], profile)
    batches = read_complete_frames(
        BytesIO(data),
        schema=schema,
        limits=limits,
        frame_limits=FrameLimits(4000, 10000),
        profile=profile,
    )
    assert len(batches) == 1
    wrong = framed(schema, [(1, "not an integer"), (2, "x")], profile)
    with pytest.raises(FrameError, match="integer"):
        read_complete_frames(
            BytesIO(wrong),
            schema=schema,
            limits=limits,
            frame_limits=FrameLimits(4000, 10000),
            profile=profile,
        )


def test_unqualified_pandas_worker_type_fails_closed():
    schema = PandasSchema((PandasField(0, "value", "float64"),))
    with pytest.raises(FrameError, match="Unsupported pandas worker field dtype"):
        read_complete_frames(
            BytesIO(framed(schema, [(0, 1.0)])),
            schema=schema,
            limits=PandasLimits(10, 2, 100, 10000, 10, 1000),
            frame_limits=FrameLimits(4000, 10000),
        )


@pytest.mark.parametrize(
    "dtype,order,value",
    [
        ("int64", "big", -2),
        ("uint64", "little", 2**64 - 1),
        ("bool", "not-applicable", True),
        ("float64", "little", -0.0),
    ],
)
def test_numpy_frames_validate_supported_scalars(dtype, order, value):
    schema = NumpySchema((0,), order, 1, dtype)
    limits = NumpyLimits(10, 2, 10000, 10, 1000)
    data = framed(schema, [(0, value)])
    assert (
        len(
            read_complete_frames(
                BytesIO(data),
                schema=schema,
                limits=limits,
                frame_limits=FrameLimits(4000, 10000),
            )
        )
        == 1
    )
    bad = framed(schema, [(0, "wrong")])
    with pytest.raises(FrameError):
        read_complete_frames(
            BytesIO(bad),
            schema=schema,
            limits=limits,
            frame_limits=FrameLimits(4000, 10000),
        )


def test_numpy_frame_rejects_noncanonical_logical_float():
    schema = NumpySchema((0,), "little", 1, "float64")
    strict = encode_record([(0, -0.0)], profile=Profile.STRICT)
    batch = RecordBatch(
        Profile.LOGICAL.identity,
        strict.words,
        array("Q", [0]),
        array("Q", [len(strict.words)]),
    )
    output = BytesIO()
    writer = FrameWriter(
        output, FrameLimits(4000, 10000), schema=schema, profile=Profile.LOGICAL
    )
    writer.write_batch(batch)
    writer.finish()
    with pytest.raises(FrameError, match="normalization profile"):
        read_complete_frames(
            BytesIO(output.getvalue()),
            schema=schema,
            limits=NumpyLimits(10, 2, 10000, 10, 1000),
            frame_limits=FrameLimits(4000, 10000),
            profile=Profile.LOGICAL,
        )
