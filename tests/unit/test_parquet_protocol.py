from array import array
from dataclasses import replace
from io import BytesIO
from struct import pack
from typing import BinaryIO, cast

import pytest

from pipewhy.formats._parquet_protocol import (
    FrameError,
    FrameLimits,
    FrameWriter,
    read_complete_frames,
)
from pipewhy.formats.parquet_schema import ParquetField, ParquetLimits, ParquetSchema
from pipewhy.normalize.batches import RecordBatch, batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def schema():
    return ParquetSchema(
        (ParquetField(1, "amount", "int64"), ParquetField(2, "name", "text", True))
    )


def limits():
    return ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 5, 1000, 100)


def batch(rows, profile=Profile.STRICT):
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    for fields in rows:
        record = encode_record(fields, profile=profile)
        offsets.append(len(words))
        lengths.append(len(record.words))
        words.extend(record.words)
    return RecordBatch(profile.identity, words, offsets, lengths)


def write_frames(batches, profile=Profile.STRICT):
    output = BytesIO()
    writer = FrameWriter(
        output, FrameLimits(4000, 10000), schema=schema(), profile=profile
    )
    for item in batches:
        writer.write_batch(item)
    writer.finish()
    return output.getvalue()


def read_frames(
    data,
    *,
    configured_schema=None,
    configured_limits=None,
    configured_frames=None,
    profile=Profile.STRICT,
):
    return read_complete_frames(
        BytesIO(data),
        schema=configured_schema or schema(),
        limits=configured_limits or limits(),
        frame_limits=configured_frames or FrameLimits(4000, 10000),
        profile=profile,
    )


def rows(batches):
    result = []
    for item in batches:
        words, offsets, lengths = batch_views(item.words, item.offsets, item.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_round_trip_and_empty_result_are_bound_to_schema_and_profile(profile):
    first = batch([[(1, -1), (2, "café")], [(1, 2), (2, None)]], profile)
    second = batch([[(1, 3), (2, "e\u0301")]], profile)
    result = read_frames(write_frames([first, second], profile), profile=profile)
    assert rows(result) == rows((first, second))
    assert all(item.profile_id == profile.identity for item in result)
    assert read_frames(write_frames([], profile), profile=profile) == ()


def test_profile_and_schema_identity_are_checked():
    data = write_frames([batch([[(1, 1), (2, "x")]])])
    with pytest.raises(FrameError, match="identity mismatch"):
        read_frames(data, profile=Profile.LOGICAL)
    changed = ParquetSchema(
        (
            ParquetField(1, "amount", "int64", True),
            ParquetField(2, "name", "text", True),
        )
    )
    with pytest.raises(FrameError, match="identity mismatch"):
        read_frames(data, configured_schema=changed)
    writer = FrameWriter(
        BytesIO(), FrameLimits(4000, 10000), schema=schema(), profile=Profile.STRICT
    )
    with pytest.raises(FrameError, match="profile mismatch"):
        writer.write_batch(batch([[(1, 1), (2, "x")]], Profile.LOGICAL))


@pytest.mark.parametrize(
    "content",
    [b"", b"H", pack(">cI", b"X", 65) + b"x" * 65, pack(">cI", b"H", 2) + b"xx"],
)
def test_invalid_initial_frame_is_rejected(content):
    with pytest.raises(FrameError):
        read_frames(content)


def test_truncation_extra_bytes_wrong_kind_and_wrong_count_are_rejected():
    valid = write_frames([batch([[(1, 1), (2, "x")]])])
    for invalid in (
        valid[:-1],
        valid + b"x",
        valid[:70] + b"X" + valid[71:],
        valid[:-1] + b"\x02",
    ):
        with pytest.raises(FrameError):
            read_frames(invalid)


def test_frame_and_total_output_limits_are_enforced_before_acceptance():
    item = batch([[(1, 1), (2, "x" * 100)]])
    writer = FrameWriter(
        BytesIO(), FrameLimits(65, 10000), schema=schema(), profile=Profile.STRICT
    )
    with pytest.raises(FrameError, match="limit exceeded"):
        writer.write_batch(item)
    data = write_frames([item])
    with pytest.raises(FrameError, match="limit exceeded"):
        read_frames(data, configured_frames=FrameLimits(65, 10000))
    with pytest.raises(FrameError, match="limit exceeded"):
        read_frames(data, configured_frames=FrameLimits(4000, 115))


def test_batch_record_word_and_total_record_limits_are_enforced():
    data = write_frames([batch([[(1, 1), (2, "a")], [(1, 2), (2, "b")]])])
    for modified in (
        replace(limits(), batch_records=1),
        replace(limits(), batch_words=1),
        replace(limits(), max_records=1),
    ):
        with pytest.raises(FrameError, match="batch dimensions"):
            read_frames(data, configured_limits=modified)


@pytest.mark.parametrize(
    "fields",
    [
        [(9, 1), (2, "x")],
        [(1, None), (2, "x")],
        [(1, 2**63), (2, "x")],
        [(1, 1), (2, b"x")],
        [(1, 1)],
    ],
)
def test_mismatched_record_values_are_rejected(fields):
    with pytest.raises(FrameError):
        read_frames(write_frames([batch([fields])]))


def test_text_field_size_is_checked():
    data = write_frames([batch([[(1, 1), (2, "café")]])])
    with pytest.raises(FrameError, match="Invalid Parquet text"):
        read_frames(data, configured_limits=replace(limits(), field_bytes=2))


def test_writer_cannot_continue_after_completion():
    writer = FrameWriter(
        BytesIO(), FrameLimits(4000, 10000), schema=schema(), profile=Profile.STRICT
    )
    writer.finish()
    with pytest.raises(FrameError, match="already complete"):
        writer.finish()


@pytest.mark.parametrize(
    "frame,total",
    [(True, 100), (64, 100), (2**32, 100), (65, 82), (65, 2**63), (65, True)],
)
def test_invalid_frame_limits_are_rejected(frame, total):
    with pytest.raises(ValueError):
        FrameLimits(cast(int, frame), cast(int, total))


def test_writer_rejects_missing_schema_partial_writes_and_empty_batches():
    with pytest.raises(TypeError):
        FrameWriter(
            BytesIO(),
            FrameLimits(4000, 10000),
            schema=cast(ParquetSchema, None),
            profile=Profile.STRICT,
        )

    class ShortWrite(BytesIO):
        def write(self, data):
            return len(data) - 1

    with pytest.raises(FrameError, match="write was incomplete"):
        FrameWriter(
            ShortWrite(),
            FrameLimits(4000, 10000),
            schema=schema(),
            profile=Profile.STRICT,
        )
    writer = FrameWriter(
        BytesIO(), FrameLimits(4000, 10000), schema=schema(), profile=Profile.STRICT
    )
    with pytest.raises(FrameError, match="batch dimensions"):
        writer.write_batch(batch([]))
    with pytest.raises(TypeError):
        read_complete_frames(
            BytesIO(),
            schema=cast(ParquetSchema, None),
            limits=limits(),
            frame_limits=FrameLimits(4000, 10000),
        )


def test_writer_reserves_space_for_completion():
    item = batch([[(1, 1), (2, "x")]])
    full = write_frames([item])
    writer = FrameWriter(
        BytesIO(),
        FrameLimits(4000, len(full) - 1),
        schema=schema(),
        profile=Profile.STRICT,
    )
    writer.write_batch(item)
    with pytest.raises(FrameError, match="limit exceeded"):
        writer.finish()


def test_stream_returning_more_bytes_than_requested_is_rejected():
    class ExcessRead:
        def read(self, size):
            return b"x" * (size + 1)

    with pytest.raises(FrameError, match="exceeded its requested read"):
        read_complete_frames(
            cast(BinaryIO, ExcessRead()),
            schema=schema(),
            limits=limits(),
            frame_limits=FrameLimits(4000, 10000),
        )


def test_invalid_frame_counts_and_record_headers_are_rejected():
    valid = bytearray(write_frames([batch([[(1, 1), (2, "x")]])]))
    wrong_counts = valid.copy()
    wrong_counts[79:83] = pack(">I", 0)
    with pytest.raises(FrameError, match="frame length"):
        read_frames(bytes(wrong_counts))
    data = bytearray(write_frames([batch([[(1, 1), (2, "x")]])]))
    data[99:107] = pack(">Q", 9)
    with pytest.raises(FrameError, match="record framing"):
        read_frames(bytes(data))


def test_noncontiguous_and_unreferenced_words_are_rejected():
    original = batch([[(1, 1), (2, "x")]])
    padded = RecordBatch(
        original.profile_id,
        array("Q", [0, *original.words]),
        array("Q", [1]),
        original.lengths,
    )
    with pytest.raises(FrameError, match="contiguous"):
        read_frames(write_frames([padded]))
    trailing = RecordBatch(
        original.profile_id,
        array("Q", [*original.words, 0]),
        original.offsets,
        original.lengths,
    )
    with pytest.raises(FrameError, match="unreferenced"):
        read_frames(write_frames([trailing]))


@pytest.mark.parametrize(
    "text_words,reason",
    [
        ([1, 120, 0], "text length"),
        ([1, 0x178], "text padding"),
        ([1, 0xFF], "text encoding"),
    ],
)
def test_malformed_text_payload_is_rejected(text_words, reason):
    words = array("Q", [1, 2, 2, 1, 4, 1, 1, 2, 6, len(text_words), *text_words])
    item = RecordBatch(
        Profile.STRICT.identity, words, array("Q", [0]), array("Q", [len(words)])
    )
    with pytest.raises(FrameError, match=reason):
        read_frames(write_frames([item]))


def test_logical_profile_rejects_non_normalized_text():
    strict = batch([[(1, 1), (2, "e\u0301")]], Profile.STRICT)
    falsely_logical = RecordBatch(
        Profile.LOGICAL.identity, strict.words, strict.offsets, strict.lengths
    )
    with pytest.raises(FrameError, match="normalization profile"):
        read_frames(
            write_frames([falsely_logical], Profile.LOGICAL), profile=Profile.LOGICAL
        )


def test_valid_looking_record_corruption_fails_the_completion_digest():
    data = bytearray(write_frames([batch([[(1, 1), (2, "x")]])]))
    data[147:155] = pack(">Q", 2)
    with pytest.raises(FrameError, match="completion"):
        read_frames(bytes(data))
