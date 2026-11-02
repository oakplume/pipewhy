from array import array
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import warnings

import pytest

from pipewhy.fingerprint.cuda import record_contributions_from_host
from pipewhy.fingerprint.records import FingerprintContext, Mode, record_contribution
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.scalars import MISSING

pytestmark = pytest.mark.cuda
FIXTURES = Path(__file__).parents[1] / "fixtures"
GOLDEN = json.loads((FIXTURES / "fingerprint_v1.json").read_bytes())


@pytest.fixture(scope="module", autouse=True)
def real_execution():
    assert not getattr(
        import_module("numba").config, "ENABLE_CUDASIM"
    ), "Hardware qualification cannot run under simulation"


@pytest.mark.parametrize("case", GOLDEN["records"], ids=lambda case: case["name"])
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("threads", [1, 32, 256])
def test_real_public_contributions_match_portable_c3_vectors(case, mode, threads):
    context = FingerprintContext(GOLDEN["schema_id"], GOLDEN["profile_id"], mode)
    words = array("Q", map(int, case["words"]))
    batch = RecordBatch(
        context.profile_id, words, array("Q", [0]), array("Q", [len(words)])
    )
    start = int(case["ordered_position"]) if mode is Mode.ORDERED else 0
    with warnings.catch_warnings(record=True) as diagnostics:
        warnings.simplefilter("always")
        result = record_contributions_from_host(
            batch, context, start=start, threads=threads
        )
    assert not diagnostics, [str(item.message) for item in diagnostics]
    actual = sum(word << (64 * limb) for limb, word in enumerate(result.value))
    assert actual == int(
        case["ordered_contribution"]
        if mode is Mode.ORDERED
        else case["multiset_contribution"]
    )
    upload = len(words) * 8 + 16 + len(context.header) + 64
    assert result.transfers.host_to_device_bytes == upload
    assert result.transfers.device_to_host_bytes == 32
    assert result.transfers.device_buffer_bytes == upload + 32


@pytest.mark.parametrize("size", [0, 127, 128, 129, 1024])
@pytest.mark.parametrize("mode", list(Mode))
def test_real_multiblock_and_duplicate_records_keep_global_order(size, mode):
    context = FingerprintContext(sha256(b"GPU multiblock").hexdigest(), mode=mode)
    record = encode_record(
        [(0, bytes(index % 256 for index in range(size))), (1, 2**64 - 1)]
    )
    pool = array("Q", [999, *record.words, 888])
    batch = RecordBatch(
        context.profile_id,
        pool,
        array("Q", [1, 1]),
        array("Q", [len(record.words)] * 2),
    )
    start = 2**64 - 3 if mode is Mode.ORDERED else 0
    result = record_contributions_from_host(batch, context, start=start)
    actual = [
        sum(
            word << (64 * limb)
            for limb, word in enumerate(result.value[row * 4 : row * 4 + 4])
        )
        for row in range(2)
    ]
    expected = [
        record_contribution(
            record, context, position=start + row if mode is Mode.ORDERED else None
        )
        for row in range(2)
    ]
    assert actual == expected


@pytest.mark.parametrize("name", ["cents", "mutated_cents", "dollars"])
def test_real_record_contributions_reconstruct_independent_literal_groups(name):
    oracle = json.loads((FIXTURES / "thin_slice_oracle.json").read_bytes())
    context = FingerprintContext(
        oracle["context"]["schema_id"], oracle["context"]["profile_id"]
    )
    group = oracle["groups"][name]
    records = [array("Q", map(int, row)) for row in group["records"]]
    batch = RecordBatch(
        context.profile_id,
        array("Q", [*records[0], *records[1]]),
        array("Q", [0, len(records[0])]),
        array("Q", list(map(len, records))),
    )
    result = record_contributions_from_host(batch, context)
    total = sum(
        sum(
            word << (64 * limb)
            for limb, word in enumerate(result.value[row * 4 : row * 4 + 4])
        )
        for row in range(2)
    ) % (1 << 256)
    assert [
        str((total >> (64 * limb)) & ((1 << 64) - 1)) for limb in range(4)
    ] == group["fingerprint_words"][4:]


def test_real_empty_gpu_input_still_qualifies_runtime_and_transfer_receipt():
    context = FingerprintContext(sha256(b"GPU empty").hexdigest())
    empty = array("Q")
    result = record_contributions_from_host(
        RecordBatch(context.profile_id, empty, empty, empty), context
    )
    assert result.value.tolist() == [] and result.transfers.device_to_host_bytes == 0
    assert result.transfers.host_to_device_bytes == len(context.header) + 64


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_real_all_scalar_types_match_reference(profile, mode):
    context = FingerprintContext(
        sha256(b"real GPU typed fields").hexdigest(), profile.identity, mode
    )
    record = encode_record(
        list(
            enumerate(
                (
                    MISSING,
                    None,
                    True,
                    -1,
                    2**64 - 1,
                    -0.0,
                    "e\u0301",
                    b"\x00\xff",
                    Decimal("1.00"),
                    datetime(2026, 10, 30, tzinfo=timezone.utc),
                )
            )
        ),
        profile=profile,
    )
    batch = RecordBatch(
        profile.identity, record.words, array("Q", [0]), array("Q", [len(record.words)])
    )
    start = 2**64 - 2 if mode is Mode.ORDERED else 0
    result = record_contributions_from_host(batch, context, start=start)
    actual = sum(word << (64 * limb) for limb, word in enumerate(result.value))
    assert actual == record_contribution(
        record, context, position=start if mode is Mode.ORDERED else None
    )
