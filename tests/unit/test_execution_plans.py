from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path

import pytest

from pipewhy.execution import ExecutionPlan, Partition, load_plan, persist_plan
from pipewhy.execution import plan as models, store
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.tables import NULL_ID

CONTEXT = FingerprintContext(sha256(b"independent execution schema").hexdigest())
PLAN = ExecutionPlan(
    "synthetic-source",
    "a" * 40,
    sha256(b"pinned source manifest").hexdigest(),
    "0",
    1,
    CONTEXT,
    3,
    (
        Partition("shard:0", 0, 2),
        Partition("shard:1", 2, 0),
        Partition("shard:2", 2, 1),
    ),
)


def test_canonical_plan_round_trip_and_stable_partition_identity():
    assert ExecutionPlan.from_bytes(PLAN.to_bytes()) == PLAN
    assert PLAN.identity == sha256(PLAN.to_bytes()).hexdigest()
    assert len({PLAN.partition_identity(index) for index in range(3)}) == 3
    changed_policy = replace(PLAN, workers=2, backend="cpu")
    assert changed_policy.identity != PLAN.identity
    assert changed_policy.partition_identity(0) == PLAN.partition_identity(0)
    for changed in (
        replace(PLAN, source_version="b" * 40),
        replace(PLAN, scope="1"),
        replace(PLAN, artifact_id=2),
        replace(PLAN, context=replace(CONTEXT, mode=Mode.ORDERED)),
    ):
        assert changed.partition_identity(0) != PLAN.partition_identity(0)


@pytest.mark.parametrize(
    "changes",
    [
        {"selector": ""},
        {"selector": "bad\0selector"},
        {"selector": None},
        {"start": True},
        {"count": -1},
        {"start": NULL_ID, "count": 1},
        {"count": NULL_ID + 1},
    ],
)
def test_partition_ranges_are_exact_uint64(changes):
    with pytest.raises(ValueError):
        replace(PLAN.partitions[0], **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"source_namespace": ""},
        {"source_version": ""},
        {"scope": None},
        {"source_identity": "A" * 64},
        {"artifact_id": NULL_ID},
        {"context": None},
        {"expected_records": False},
        {"partitions": []},
        {"partitions": ()},
        {"partitions": (object(),)},
        {"partitions": (Partition("x", 1, 3),)},
        {"partitions": (Partition("x", 0, 0), Partition("x", 0, 0))},
        {"partitions": (Partition("x", 0, 2),)},
        {"backend": "cuda"},
        {"backend": "auto"},
        {"workers": 0},
        {"workers": 62},
        {"max_attempts": True},
        {"max_attempts": 11},
        {"timeout_ms": 0},
        {"batch_size": 65537},
    ],
)
def test_invalid_scope_policy_and_partition_inventories_fail(changes):
    with pytest.raises(ValueError):
        replace(PLAN, **changes)


@pytest.mark.parametrize("index", [-1, True, 3])
def test_unknown_partition_index_is_not_python_negative_indexing(index):
    with pytest.raises(ValueError, match="index"):
        PLAN.partition_identity(index)


@pytest.mark.parametrize(
    "mutation",
    [
        "version",
        "algorithm",
        "context",
        "partitions",
        "extra",
        "integer",
        "leading-zero",
        "source-fields",
        "policy-fields",
        "partition-fields",
    ],
)
def test_wire_incompatibilities_are_not_silently_accepted(mutation):
    document = json.loads(PLAN.to_bytes())
    if mutation == "version":
        document["version"] = True
    elif mutation == "algorithm":
        document["source"]["algorithm_id"] = "a" * 64
    elif mutation == "context":
        document["source"]["context_id"] = "a" * 64
    elif mutation == "partitions":
        document["partitions"] = {}
    elif mutation == "extra":
        document["unexpected"] = 1
    elif mutation == "integer":
        document["expected_records"] = 3
    elif mutation == "leading-zero":
        document["policy"]["workers"] = "04"
    elif mutation == "source-fields":
        document["source"]["extra"] = 1
    elif mutation == "policy-fields":
        del document["policy"]["timeout_ms"]
    else:
        document["partitions"][0]["extra"] = 1
    with pytest.raises(ValueError):
        ExecutionPlan.from_bytes(json.dumps(document).encode())


def test_duplicate_json_keys_and_metadata_limits():
    with pytest.raises(ValueError, match="Duplicate"):
        ExecutionPlan.from_bytes(b'{"version":1,"version":1}')
    with pytest.raises(ValueError, match="4 MiB"):
        ExecutionPlan.from_bytes(b" " * (models.MAX_PLAN_BYTES + 1))
    large = replace(PLAN, source_namespace="x" * models.MAX_PLAN_BYTES)
    with pytest.raises(ValueError, match="4 MiB"):
        large.to_bytes()


def test_atomic_plan_persistence_and_idempotent_reopen(tmp_path):
    directory = persist_plan(tmp_path, PLAN)
    assert directory == tmp_path / PLAN.identity
    assert load_plan(directory) == PLAN
    original = (directory / "plan.json").read_bytes()
    assert persist_plan(tmp_path, PLAN) == directory
    assert (directory / "plan.json").read_bytes() == original
    assert not list(directory.glob("*.partial"))


def test_content_changed_under_existing_identity_is_rejected(tmp_path):
    directory = persist_plan(tmp_path, PLAN)
    (directory / "plan.json").write_bytes(replace(PLAN, workers=2).to_bytes())
    with pytest.raises(ValueError, match="directory identity"):
        load_plan(directory)
    with pytest.raises(ValueError):
        persist_plan(tmp_path, PLAN)
    assert not list(directory.glob("*.partial"))


def test_unsafe_plan_entry_and_directory_are_rejected(tmp_path, monkeypatch):
    directory = tmp_path / PLAN.identity
    (directory / "plan.json").mkdir(parents=True)
    with pytest.raises(ValueError, match="regular files"):
        load_plan(directory)
    monkeypatch.setattr(Path, "is_symlink", lambda path: path == directory)
    with pytest.raises(ValueError, match="symlink"):
        persist_plan(tmp_path, PLAN)


def test_disk_failure_never_publishes_partial_plan(tmp_path, monkeypatch):
    def fail(descriptor):
        raise OSError("disk sync failed")

    monkeypatch.setattr(store.os, "fsync", fail)
    with pytest.raises(OSError, match="disk sync failed"):
        persist_plan(tmp_path, PLAN)
    assert list((tmp_path / PLAN.identity).iterdir()) == []


def test_empty_source_has_an_explicit_verified_partition():
    empty = replace(PLAN, expected_records=0, partitions=(Partition("empty:0", 0, 0),))
    assert ExecutionPlan.from_bytes(empty.to_bytes()) == empty
