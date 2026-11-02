from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.compare import Flags, Reason, Status, compare
from pipewhy.fingerprint.records import Mode
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "comparison_v1.json").read_text(
        encoding="utf-8"
    )
)


def _context(base, changes):
    changes = dict(changes)
    fingerprint = base.fingerprint
    if "schema" in changes:
        fingerprint = replace(
            fingerprint, schema_id=sha256(changes.pop("schema").encode()).hexdigest()
        )
    if "profile" in changes:
        fingerprint = replace(
            fingerprint, profile_id=Profile(changes.pop("profile")).identity
        )
    if "profile_id" in changes:
        fingerprint = replace(fingerprint, profile_id=changes.pop("profile_id"))
    if "mode" in changes:
        fingerprint = replace(fingerprint, mode=Mode(changes.pop("mode")))
    if "capture_failures" in changes:
        changes["capture_failures"] = tuple(changes["capture_failures"])
    return replace(base, fingerprint=fingerprint, **changes)


@pytest.mark.parametrize("case", FIXTURE["cases"], ids=lambda case: case["name"])
def test_comparison_against_manually_specified_portable_truth_table(
    observations, comparison_context, after_context, case
):
    before = observations(
        case["before"],
        context=_context(comparison_context, case.get("before_context", {})),
    )
    after = observations(
        case["after"], context=_context(after_context, case.get("after_context", {}))
    )
    result = compare(before, after, resolution=case.get("resolution", "dataset"))
    assert result.overall is Status[case["overall"]]
    assert list(
        zip(
            result.columns["artifact_id"],
            (Status(value).name for value in result.columns["status"]),
            (Reason(value).name for value in result.columns["reason"]),
            strict=True,
        )
    ) == [tuple(row) for row in case["expected"]]
    for identifier, required in case.get("required_flags", {}).items():
        row = result.columns["artifact_id"].tolist().index(int(identifier))
        for flag in required:
            assert result.columns["flags"][row] & Flags[flag]
    if "before_labels" in case:
        before_labels, after_labels = LabelDictionary(), LabelDictionary()
        for label in case["before_labels"]:
            before_labels.intern(label)
        for label in case["after_labels"]:
            after_labels.intern(label)
        assert before_labels.resolve(0) != after_labels.resolve(1)
        assert result.columns["before_index"].tolist() == [1, 0]
        assert result.columns["after_index"].tolist() == [0, 1]


def test_published_result_schema_and_consumer_projection(observations, after_context):
    schema = json.loads(
        (
            Path(__file__).parents[1] / "fixtures" / "comparison_schema_v1.json"
        ).read_text(encoding="utf-8")
    )
    result = compare(
        observations([{"id": 0, "level": 0}, {"id": 1, "parent": 0}]),
        observations(
            [{"id": 0, "level": 0}, {"id": 1, "parent": 0, "status": 2}],
            context=after_context,
        ),
    )
    assert result.schema_version == schema["schema_version"]
    assert str(NULL_ID) == schema["null_id"]
    assert {member.name: member.value for member in Status} == schema["statuses"]
    assert {member.name: member.value for member in Reason} == schema["reasons"]
    assert {member.name: member.value for member in Flags} == {
        name: 1 << bit for name, bit in schema["flag_bits"].items()
    }
    assert {name: values.format for name, values in result.columns.items()} == schema[
        "column_dtypes"
    ]
    # Consumer projection retains independent uncertainty and the raw observation links.
    projection = {
        "schema": result.schema_version,
        "before": result.before.snapshot_id,
        "after": result.after.snapshot_id,
        "resolution": result.resolution,
        "id": str(result.columns["artifact_id"][1]),
        "status": Status(result.columns["status"][1]).name,
        "reason": Reason(result.columns["reason"][1]).name,
        "unknown": bool(result.columns["flags"][0] & Flags.SUBTREE_UNKNOWN),
        "before_observation": str(result.columns["before_observation_id"][1]),
        "after_observation": str(result.columns["after_observation_id"][1]),
    }
    assert json.loads(json.dumps(projection)) == {
        "schema": "1.0",
        "before": "a" * 32,
        "after": "b" * 32,
        "resolution": "dataset",
        "id": "1",
        "status": "UNKNOWN",
        "reason": "READ_ERROR",
        "unknown": True,
        "before_observation": "101",
        "after_observation": "101",
    }
