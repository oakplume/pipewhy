from array import array
import json
from pathlib import Path

import pytest

from pipewhy.fingerprint.records import (
    ALGORITHM_ID,
    FingerprintContext,
    record_contribution,
)
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.records import EncodedRecord

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "fingerprint_v1.json").read_text(
        encoding="utf-8"
    )
)


def context(mode="multiset"):
    return FingerprintContext(FIXTURE["schema_id"], FIXTURE["profile_id"], mode)


def record(words):
    return EncodedRecord(FIXTURE["profile_id"], array("Q", map(int, words)))


def test_portable_context_metadata_matches_exact_contract():
    assert ALGORITHM_ID == FIXTURE["algorithm_id"]
    for mode in ("multiset", "ordered"):
        assert context(mode).header.hex() == FIXTURE["headers"][mode]


@pytest.mark.parametrize("case", FIXTURE["records"], ids=lambda case: case["name"])
def test_complete_record_contributions_match_portable_vectors(case):
    assert record_contribution(record(case["words"]), context()) == int(
        case["multiset_contribution"]
    )
    assert record_contribution(
        record(case["words"]),
        context("ordered"),
        position=int(case["ordered_position"]),
    ) == int(case["ordered_contribution"])


@pytest.mark.parametrize("case", FIXTURE["datasets"], ids=lambda case: case["name"])
def test_dataset_state_matches_portable_vector(case):
    result = fingerprint(
        (record(words) for words in case["records"]),
        context(case["mode"]),
        start=case["start"],
    )
    expected = array("Q", map(int, case["state_words"]))
    assert result.words == expected
    assert FingerprintState.from_words(context(case["mode"]), expected) == result


@pytest.mark.parametrize("case", FIXTURE["arithmetic"], ids=lambda case: case["name"])
def test_hand_derived_arithmetic_matches_wire_words(case):
    left = FingerprintState.from_words(context(), array("Q", map(int, case["left"])))
    right = FingerprintState.from_words(context(), array("Q", map(int, case["right"])))
    result = left.merge(right) if case["operation"] == "merge" else left.remove(right)
    assert result.words.tolist() == [int(word) for word in case["expected"]]
