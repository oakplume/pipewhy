from array import array
from collections.abc import Buffer

import pytest

from pipewhy.model.tables import NULL_ID, validate_payloads


def values(count: int = 2) -> dict[str, Buffer]:
    return {
        "value_id": array("Q", range(count)),
        "artifact_id": array("Q", [1] * count),
        "field_id": array("Q", [5] * count),
        "type_id": array("B", [0] * count),
        "payload_offset": array("Q", [0] * count),
        "payload_length": array("Q", [0] * count),
        "payload_words": array("Q"),
        "validity_bitmap": array("Q", [0] * ((count + 63) // 64)),
    }


def observations() -> dict[str, Buffer]:
    return {
        "observation_id": array("Q", [1, 2]),
        "artifact_id": array("Q", [10, 20]),
        "snapshot_id": array("Q", [1, 1]),
        "observed_at_ns": array("Q", [0, 1000]),
        "status_id": array("B", [1, 0]),
        "policy_id": array("Q", [1, 1]),
        "algorithm_id": array("Q", [1, 1]),
        "fingerprint_offset": array("Q", [0, 1]),
        "fingerprint_length": array("Q", [1, 0]),
        "fingerprint_words": array("Q", [42]),
    }


@pytest.mark.parametrize("count", [0, 1, 2, 63, 64, 65, 128, 129])
def test_empty_payloads_and_nulls_across_bitmap_boundaries(count):
    validate_payloads("values", values(count))


def test_validity_uses_low_bits_first_and_allows_shared_slices():
    columns = values(65)
    columns["payload_words"] = array("Q", [10, 20])
    columns["validity_bitmap"] = array("Q", [1, 1])
    columns["payload_length"] = array("Q", [2] + [0] * 63 + [2])
    validate_payloads("values", columns)


def test_present_empty_value_and_slice_at_end_are_valid():
    columns = values()
    columns["payload_words"] = array("Q", [20])
    columns["payload_offset"] = array("Q", [1, 1])
    columns["validity_bitmap"] = array("Q", [1])
    validate_payloads("values", columns)


@pytest.mark.parametrize(
    "offset,length", [(1, 1), (2, 0), (0, 2), (NULL_ID, 1), (1, NULL_ID)]
)
def test_payload_word_bounds_never_wrap(offset, length):
    columns = values(1)
    columns["payload_words"] = array("Q", [20])
    columns["payload_offset"] = array("Q", [offset])
    columns["payload_length"] = array("Q", [length])
    columns["validity_bitmap"] = array("Q", [1])
    with pytest.raises(ValueError, match="slice exceeds"):
        validate_payloads("values", columns)


@pytest.mark.parametrize(
    "bitmap,error",
    [
        ([], "word count"),
        ([0, 0], "word count"),
        ([4], "tail padding"),
        ([NULL_ID], "tail padding"),
    ],
)
def test_malformed_bitmap_is_rejected(bitmap, error):
    columns = values()
    columns["validity_bitmap"] = array("Q", bitmap)
    with pytest.raises(ValueError, match=error):
        validate_payloads("values", columns)


def test_null_row_cannot_have_nonempty_payload():
    columns = values(1)
    columns["payload_words"] = array("Q", [20])
    columns["payload_length"] = array("Q", [1])
    with pytest.raises(ValueError, match="Null values"):
        validate_payloads("values", columns)


def test_capture_and_unknown_observations_have_different_state_lengths():
    validate_payloads("observations", observations())


@pytest.mark.parametrize(
    "statuses,error",
    [
        ([0, 0], "Capture state"),
        ([1, 1], "Capture state"),
        ([3, 0], "Unknown observation"),
    ],
)
def test_observation_status_must_match_capture(statuses, error):
    columns = observations()
    columns["status_id"] = array("B", statuses)
    with pytest.raises(ValueError, match=error):
        validate_payloads("observations", columns)


def test_error_status_has_no_fingerprint():
    columns = observations()
    columns["status_id"] = array("B", [1, 2])
    validate_payloads("observations", columns)


def test_fingerprint_slice_must_fit():
    columns = observations()
    columns["fingerprint_length"] = array("Q", [2, 0])
    with pytest.raises(ValueError, match="fingerprint slice exceeds"):
        validate_payloads("observations", columns)
