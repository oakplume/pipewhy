from array import array
from collections.abc import Buffer
from hashlib import sha256

import pytest

from pipewhy.fingerprint import cpu
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import encode_record

CONTEXT = FingerprintContext(sha256(b"field 0 uint64").hexdigest())


@pytest.mark.parametrize("role", [0, 1, 2], ids=["words", "offsets", "lengths"])
@pytest.mark.parametrize(
    "kind",
    ["signed", "narrow", "float", "strided", "matrix", "big_endian"],
)
def test_dispatch_rejects_unsupported_views_before_kernel_entry(
    role, kind, monkeypatch
):
    buffers: list[Buffer] = [
        array("Q", [1, 2, 1, 0, 4, 1, 42]),
        array("Q", [0]),
        array("Q", [7]),
    ]
    invalid: Buffer
    if kind == "signed":
        invalid = array("q", [0])
    elif kind == "narrow":
        invalid = array("I", [0])
    elif kind == "float":
        invalid = array("d", [0])
    elif kind == "strided":
        invalid = memoryview(array("Q", [0] * 4))[::2]
    elif kind == "matrix":
        invalid = memoryview(array("Q", [0] * 4)).cast("B").cast("Q", shape=(2, 2))
    elif kind == "big_endian":
        import numpy as np

        invalid = np.array([0], dtype=">u8")
    else:
        raise AssertionError(f"Unknown invalid-view fixture: {kind}")
    buffers[role] = invalid

    def forbidden():
        raise AssertionError("View validation must precede CPU entry")

    monkeypatch.setattr(cpu, "_runtime", forbidden)
    with pytest.raises((ValueError, TypeError)):
        cpu.fingerprint_batch(*buffers, CONTEXT, partitions=3)


@pytest.mark.parametrize("role", [0, 1, 2], ids=["words", "offsets", "lengths"])
@pytest.mark.parametrize("invalid", [None])
def test_dispatch_rejects_nonbuffer_inputs(role, invalid):
    buffers = [array("Q", [1, 2, 1, 0, 4, 1, 42]), array("Q", [0]), array("Q", [7])]
    buffers[role] = invalid
    with pytest.raises(TypeError):
        cpu.fingerprint_batch(*buffers, CONTEXT)


@pytest.mark.parametrize(
    "words",
    [
        [],
        [1, 2],
        [2, 2, 0],
        [1, 3, 0],
        [1, 2, 1],
        [1, 2, 1, 0, 255, 0],
        [1, 2, 1, NULL_ID, 4, 0],
        [1, 2, 1, 0, 4, NULL_ID],
        [1, 2, 0, 99],
        [1, 2, 2, 1, 4, 0, 0, 4, 0],
        [1, 2, 2, 0, 4, 0, 0, 4, 0],
    ],
)
def test_dispatch_rejects_malformed_c2_frames_before_kernel_entry(words, monkeypatch):
    def forbidden():
        raise AssertionError("C2 validation must precede CPU entry")

    monkeypatch.setattr(cpu, "_runtime", forbidden)
    with pytest.raises(ValueError):
        cpu.fingerprint_batch(
            array("Q", words), array("Q", [0]), array("Q", [len(words)]), CONTEXT
        )


@pytest.mark.parametrize("offset,length", [(NULL_ID, 0), (0, NULL_ID), (8, 0), (6, 2)])
def test_nonoverflowing_slice_bounds_precede_native_entry(offset, length, monkeypatch):
    def forbidden():
        raise AssertionError("Slice bounds must precede CPU entry")

    monkeypatch.setattr(cpu, "_runtime", forbidden)
    with pytest.raises(ValueError, match="bounds"):
        cpu.fingerprint_batch(
            array("Q", [1, 2, 1, 0, 4, 1, 42]),
            array("Q", [offset]),
            array("Q", [length]),
            CONTEXT,
        )


def test_native_result_owns_state_and_does_not_modify_borrowed_inputs():
    record = encode_record([(0, 42)])
    words, offsets, lengths = (
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
    )
    originals = [buffer.tobytes() for buffer in (words, offsets, lengths)]
    result = cpu.fingerprint_batch(words, offsets, lengths, CONTEXT)
    expected = fingerprint([record], CONTEXT)
    assert result == expected
    assert [buffer.tobytes() for buffer in (words, offsets, lengths)] == originals
    words[-1] = 43
    offsets[0] = NULL_ID
    lengths[0] = NULL_ID
    assert result == expected


def test_native_compilation_failure_is_not_a_reference_fallback(monkeypatch):
    record = encode_record([(0, 42)])
    runtime = cpu._runtime()

    def broken(*args):
        raise RuntimeError("Native compilation failed")

    replacement = (*runtime[:3], broken, *runtime[4:])
    monkeypatch.setattr(cpu, "_runtime", lambda: replacement)
    with pytest.raises(RuntimeError, match="Native compilation failed"):
        cpu.fingerprint_batch(
            record.words, array("Q", [0]), array("Q", [len(record.words)]), CONTEXT
        )
