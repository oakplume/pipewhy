from array import array
import builtins
from dataclasses import replace
from hashlib import blake2b, sha256
import json
from pathlib import Path
import random

import pytest

from pipewhy.fingerprint import _cpu_kernels as kernels
from pipewhy.fingerprint.cpu import IV, _runtime, record_contributions
from pipewhy.fingerprint.records import FingerprintContext, Mode, record_contribution
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import encode_record

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "fingerprint_v1.json").read_text(
        encoding="utf-8"
    )
)


def _integer(limbs):
    return sum(int(limb) << (64 * index) for index, limb in enumerate(limbs))


def _python_digest(header, words, *, position=0, ordered=False):
    state, lanes, message = [0] * 8, [0] * 16, [0] * 16
    kernels.hash_record(
        header, words, 0, len(words), position, ordered, state, lanes, message, IV
    )
    return _integer(state[:4])


def test_python_and_native_lane_mixing_against_independent_integer_steps():
    np, compiled = _runtime()[0], _runtime()[2]
    generator = random.Random(20261030)
    for _ in range(40):
        lanes = [generator.getrandbits(64) for _ in range(16)]
        expected = lanes.copy()
        x, y = generator.getrandbits(64), generator.getrandbits(64)
        a, b, c, d = 1, 5, 9, 13

        def rotate(value, shift):
            return ((value & NULL_ID) >> shift) | ((value << (64 - shift)) & NULL_ID)

        expected[a] = (expected[a] + expected[b] + x) % 2**64
        expected[d] = rotate(expected[d] ^ expected[a], 32)
        expected[c] = (expected[c] + expected[d]) % 2**64
        expected[b] = rotate(expected[b] ^ expected[c], 24)
        expected[a] = (expected[a] + expected[b] + y) % 2**64
        expected[d] = rotate(expected[d] ^ expected[a], 16)
        expected[c] = (expected[c] + expected[d]) % 2**64
        expected[b] = rotate(expected[b] ^ expected[c], 63)
        native = np.array(lanes, dtype=np.uint64)
        kernels.mix(lanes, a, b, c, d, x, y)
        compiled(native, a, b, c, d, np.uint64(x), np.uint64(y))
        assert lanes == expected
        assert native.tolist() == expected
    assert compiled.nopython_signatures


@pytest.mark.parametrize("case", FIXTURE["records"], ids=lambda case: case["name"])
@pytest.mark.parametrize("ordered", [False, True])
def test_python_and_native_record_digest_against_portable_golden_vectors(case, ordered):
    context = FingerprintContext(
        FIXTURE["schema_id"],
        FIXTURE["profile_id"],
        Mode.ORDERED if ordered else Mode.MULTISET,
    )
    words = array("Q", map(int, case["words"]))
    position = int(case["ordered_position"]) if ordered else 0
    expected = int(
        case["ordered_contribution"] if ordered else case["multiset_contribution"]
    )
    assert (
        _python_digest(context.header, words, position=position, ordered=ordered)
        == expected
    )
    result = record_contributions(
        words, array("Q", [0]), array("Q", [len(words)]), context, start=position
    )
    assert _integer(result) == expected
    assert _runtime()[1].nopython_signatures


@pytest.mark.parametrize(
    "size", [0, 1, 7, 8, 15, 16, 127, 128, 129, 255, 256, 257, 1024]
)
def test_multiblock_binary_payloads_match_hashlib(size):
    context = FingerprintContext(sha256(b"binary field").hexdigest())
    record = encode_record([(0, bytes(index % 256 for index in range(size)))])
    message = context.header + record.words.tobytes()
    expected = int.from_bytes(
        blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest(), "little"
    )
    assert _python_digest(context.header, record.words) == expected
    assert (
        _integer(
            record_contributions(
                record.words, array("Q", [0]), array("Q", [len(record.words)]), context
            )
        )
        == expected
    )


@pytest.mark.parametrize("ordered", [False, True])
def test_numpy_byte_scalars_keep_full_message_words_in_python_and_native_execution(
    ordered,
):
    np = _runtime()[0]
    context = FingerprintContext(
        sha256(b"numpy byte promotion regression").hexdigest(),
        mode=Mode.ORDERED if ordered else Mode.MULTISET,
    )
    record = encode_record([(0, bytes(range(256))), (1, NULL_ID)])
    position = NULL_ID - 1 if ordered else 0
    message = (
        context.header
        + (position.to_bytes(8, "little") if ordered else b"")
        + record.words.tobytes()
    )
    expected = int.from_bytes(
        blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest(), "little"
    )
    state, lanes, block = (np.empty(size, dtype=np.uint64) for size in (8, 16, 16))
    kernels.hash_record(
        np.frombuffer(context.header, dtype=np.uint8),
        np.array(record.words, dtype=np.uint64),
        0,
        len(record.words),
        np.uint64(position),
        ordered,
        state,
        lanes,
        block,
        np.array(IV, dtype=np.uint64),
    )
    assert _integer(state[:4]) == expected
    assert (
        _integer(
            record_contributions(
                record.words,
                array("Q", [0]),
                array("Q", [len(record.words)]),
                context,
                start=position,
            )
        )
        == expected
    )


def test_record_slices_keep_order_duplicates_and_uint64_position_boundaries():
    context = FingerprintContext(
        sha256(b"field 0 uint64").hexdigest(), mode=Mode.ORDERED
    )
    records = [encode_record([(0, value)]) for value in (NULL_ID, 0, NULL_ID)]
    pool, offsets, lengths = array("Q", [999]), array("Q"), array("Q")
    for record in records:
        offsets.append(len(pool))
        lengths.append(len(record.words))
        pool.extend(record.words)
    start = NULL_ID - 3
    result = record_contributions(pool, offsets, lengths, context, start=start)
    assert [
        _integer(result[index : index + 4]) for index in range(0, len(result), 4)
    ] == [
        record_contribution(record, context, position=start + index)
        for index, record in enumerate(records)
    ]
    assert (
        record_contributions(
            array("Q"), array("Q"), array("Q"), context, start=NULL_ID
        ).tolist()
        == []
    )


@pytest.mark.parametrize(
    "buffers,changes,error,message",
    [
        ((array("I"), array("Q"), array("Q")), {}, TypeError, "uint64"),
        ((array("Q"), array("Q", [0]), array("Q")), {}, ValueError, "align"),
        (
            (array("Q"), array("Q", [1]), array("Q", [NULL_ID])),
            {},
            ValueError,
            "bounds",
        ),
        ((array("Q", [9]), array("Q", [0]), array("Q", [1])), {}, ValueError, "header"),
        ((array("Q"), array("Q"), array("Q")), {"start": True}, ValueError, "start"),
        ((array("Q"), array("Q"), array("Q")), {"start": 1}, ValueError, "start"),
    ],
)
def test_invalid_batches_fail_before_native_entry(
    buffers, changes, error, message, monkeypatch
):
    def forbidden():
        raise AssertionError("Native entry must follow validation")

    monkeypatch.setattr("pipewhy.fingerprint.cpu._runtime", forbidden)
    context = FingerprintContext(sha256(b"schema").hexdigest())
    with pytest.raises(error, match=message):
        record_contributions(*buffers, context, **changes)


def test_invalid_context_overflow_and_unaligned_buffer():
    context = FingerprintContext(sha256(b"schema").hexdigest())
    record = encode_record([(0, 42)])
    offsets, lengths = array("Q", [0]), array("Q", [len(record.words)])
    with pytest.raises(OverflowError, match="range"):
        record_contributions(
            record.words,
            offsets,
            lengths,
            replace(context, mode=Mode.ORDERED),
            start=NULL_ID,
        )
    unaligned = memoryview(b"x" + record.words.tobytes())[1:].cast("Q")
    assert _integer(
        record_contributions(unaligned, offsets, lengths, context)
    ) == record_contribution(record, context)


@pytest.mark.parametrize("invalid", [None, 1, "strict-v1"])
def test_invalid_fingerprint_context_fails_explicitly(invalid):
    with pytest.raises(TypeError, match="context"):
        record_contributions(array("Q"), array("Q"), array("Q"), invalid)


@pytest.mark.parametrize("missing", ["numpy", "numba", "broken_transitive"])
def test_missing_cpu_extra_is_actionable_but_broken_dependencies_propagate(
    monkeypatch, missing
):
    original = builtins.__import__

    def intercept(name, *args, **kwargs):
        if name == "numpy":
            raise ModuleNotFoundError("deliberately missing", name=missing)
        return original(name, *args, **kwargs)

    _runtime.cache_clear()
    monkeypatch.setattr(builtins, "__import__", intercept)
    if missing == "broken_transitive":
        with pytest.raises(ModuleNotFoundError, match="deliberately"):
            _runtime()
    else:
        with pytest.raises(ImportError, match=r"pipewhy\[cpu\]"):
            _runtime()
