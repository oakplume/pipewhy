"""Explicit arithmetic probe for the isolated Numba-CUDA compiler environment."""

import argparse
from importlib import import_module, metadata
import json
from pathlib import Path
import random
from types import ModuleType

import numpy as np

from pipewhy.fingerprint import _cpu_kernels as kernels
from pipewhy.fingerprint.cpu import IV
from pipewhy.fingerprint.records import FingerprintContext, Mode

# The simulator replaces this module global while a kernel runs.
cuda: ModuleType
uint64: object


def _mix_rows(inputs, operands, output):
    row = cuda.grid(1)
    if row < len(inputs):
        lanes = cuda.local.array(16, uint64)
        for index in range(16):
            lanes[index] = inputs[row, index]
        kernels.mix(lanes, 1, 5, 9, 13, operands[row, 0], operands[row, 1])
        for index in range(16):
            output[row, index] = lanes[index]


def _record_rows(header, words, offsets, lengths, positions, ordered, iv, output):
    row = cuda.grid(1)
    if row < len(offsets):
        state = cuda.local.array(8, uint64)
        lanes = cuda.local.array(16, uint64)
        message = cuda.local.array(16, uint64)
        kernels.hash_record(
            header,
            words,
            offsets[row],
            lengths[row],
            positions[row],
            ordered,
            state,
            lanes,
            message,
            iv,
        )
        for limb in range(4):
            output[row, limb] = state[limb]


def _expected_mix(lanes, x, y):
    lanes = lanes.copy()
    mask = 2**64 - 1

    def rotate(value, shift):
        return (value >> shift) | ((value << (64 - shift)) & mask)

    lanes[1] = (lanes[1] + lanes[5] + x) & mask
    lanes[13] = rotate(lanes[13] ^ lanes[1], 32)
    lanes[9] = (lanes[9] + lanes[13]) & mask
    lanes[5] = rotate(lanes[5] ^ lanes[9], 24)
    lanes[1] = (lanes[1] + lanes[5] + y) & mask
    lanes[13] = rotate(lanes[13] ^ lanes[1], 16)
    lanes[9] = (lanes[9] + lanes[13]) & mask
    lanes[5] = rotate(lanes[5] ^ lanes[9], 63)
    return lanes


def _records(kernel, context, records, positions):
    offsets, total = [], 0
    for record in records:
        offsets.append(total)
        total += len(record)
    inputs = (
        np.frombuffer(context.header, dtype=np.uint8),
        np.array([int(word) for record in records for word in record], dtype=np.uint64),
        np.array(offsets, dtype=np.uint64),
        np.array(list(map(len, records)), dtype=np.uint64),
        np.array(positions, dtype=np.uint64),
        np.array(IV, dtype=np.uint64),
    )
    header, words, starts, sizes, positions, iv = [
        cuda.to_device(value) for value in inputs
    ]
    output = cuda.device_array((len(records), 4), dtype=np.uint64)
    kernel[(len(records) + 31) // 32, 32](
        header,
        words,
        starts,
        sizes,
        positions,
        context.mode is Mode.ORDERED,
        iv,
        output,
    )
    cuda.synchronize()
    return [
        sum(int(word) << (64 * limb) for limb, word in enumerate(row))
        for row in output.copy_to_host()
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture_directory", type=Path)
    parser.add_argument("--mode", choices=("real", "simulation"), default="real")
    arguments = parser.parse_args()
    if (
        metadata.version("numba-cuda") != "0.30.4"
        or metadata.version("numpy") != "2.4.6"
    ):
        raise RuntimeError(
            "This compiler probe requires the recorded Numba-CUDA0.30.4/NumPy2.4.6 environment"
        )
    numba = import_module("numba")
    # Numba generates config globals; the optional CUDA plugin supplies its registry.
    simulated = bool(getattr(numba.config, "ENABLE_CUDASIM"))
    if simulated != (arguments.mode == "simulation"):
        raise RuntimeError(
            "Probe mode must match NUMBA_ENABLE_CUDASIM at process startup"
        )
    global cuda, uint64
    cuda = import_module("numba.cuda")
    uint64 = numba.uint64
    if not cuda.is_available():
        raise RuntimeError(
            "The explicitly selected CUDA compiler target is unavailable"
        )
    register = getattr(import_module("numba.cuda.extending"), "register_jitable")
    for function in (
        kernels.add64,
        kernels.rotate_right,
        kernels.mix,
        kernels.compress,
        kernels.message_byte,
        kernels.hash_record,
    ):
        register(function)
    mix, records = cuda.jit(_mix_rows), cuda.jit(_record_rows)
    generator = random.Random(20261030)
    inputs = [[generator.getrandbits(64) for _ in range(16)] for _ in range(40)]
    operands = [[generator.getrandbits(64), generator.getrandbits(64)] for _ in inputs]
    output = cuda.device_array((len(inputs), 16), dtype=np.uint64)
    device_inputs = cuda.to_device(np.array(inputs, dtype=np.uint64))
    device_operands = cuda.to_device(np.array(operands, dtype=np.uint64))
    mix[2, 32](device_inputs, device_operands, output)
    cuda.synchronize()
    assert output.copy_to_host().tolist() == [
        _expected_mix(row, *pair) for row, pair in zip(inputs, operands, strict=True)
    ]
    fixture = json.loads(
        (arguments.fixture_directory / "fingerprint_v1.json").read_bytes()
    )
    checked = 0
    for ordered in (False, True):
        context = FingerprintContext(
            fixture["schema_id"],
            fixture["profile_id"],
            Mode.ORDERED if ordered else Mode.MULTISET,
        )
        cases = fixture["records"]
        positions = [int(case["ordered_position"]) if ordered else 0 for case in cases]
        actual = _records(
            records, context, [case["words"] for case in cases], positions
        )
        expected = [
            int(
                case["ordered_contribution"]
                if ordered
                else case["multiset_contribution"]
            )
            for case in cases
        ]
        assert actual == expected
        checked += len(cases)
    oracle = json.loads(
        (arguments.fixture_directory / "thin_slice_oracle.json").read_bytes()
    )
    for name, group in oracle["groups"].items():
        context = FingerprintContext(
            oracle["context"]["schema_id"], oracle["context"]["profile_id"]
        )
        actual = _records(records, context, group["records"], [0, 0])
        total = sum(actual) % (1 << 256)
        state = [1, 0, (1 << 64) - 1, len(actual)] + [
            (total >> (64 * limb)) & ((1 << 64) - 1) for limb in range(4)
        ]
        assert list(map(str, state)) == group["fingerprint_words"], name
        checked += len(actual)
    print(
        json.dumps(
            {
                "format": "pipewhy.cuda-math-proof",
                "version": 1,
                "simulated": simulated,
                "device": None if simulated else str(cuda.get_current_device().name),
                "mix_vectors": len(inputs),
                "record_contributions": checked,
                "portable_modes": ["multiset", "ordered"],
                "literal_groups": 3,
                "reduction": "host only; GPU reduction remains unqualified",
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
