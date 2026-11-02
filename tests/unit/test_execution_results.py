from dataclasses import replace
from hashlib import sha256
import json

import pytest

from pipewhy.execution.plan import ExecutionPlan, Partition, MAX_PLAN_BYTES
from pipewhy.execution.results import TaskIdentity, WorkerResult
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.records import encode_record

RUN = "a" * 32
CONTEXT = FingerprintContext(sha256(b"worker test field0").hexdigest())
PLAN = ExecutionPlan(
    "test-source",
    "v1",
    sha256(b"source manifest").hexdigest(),
    "0",
    1,
    CONTEXT,
    3,
    (Partition("range:0", 0, 2), Partition("range:1", 2, 1)),
)
RECORD = encode_record([(0, "independent worker oracle")])


def completed(plan=PLAN, index=0):
    part = plan.partitions[index]
    start = part.start if plan.context.mode is Mode.ORDERED else 0
    state = fingerprint([RECORD] * part.count, plan.context, start=start)
    return (
        WorkerResult(
            TaskIdentity.from_plan(plan, index, RUN),
            1,
            "COMPLETE",
            tuple(state.words),
            part.count,
        ),
        state,
    )


@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("index", [0, 1])
def test_worker_state_round_trip_and_assigned_global_ranges(mode, index):
    plan = replace(PLAN, context=replace(CONTEXT, mode=mode))
    result, expected = completed(plan, index)
    assert WorkerResult.from_bytes(result.to_bytes()) == result
    validated = result.validate(plan, RUN)
    assert validated.partition_index == index
    assert validated.state == expected


def test_failed_work_has_progress_but_no_comparable_state():
    result = WorkerResult(
        TaskIdentity.from_plan(PLAN, 0, RUN),
        1,
        "FAILED",
        (),
        1,
        "ENRON_SOURCE_INTEGRITY_FAILED",
    )
    assert result.validate(PLAN, RUN).state is None
    assert WorkerResult.from_bytes(result.to_bytes()) == result
    transient = replace(result, reason="WORKER_LOST", retryable=True)
    assert transient.validate(PLAN, RUN).state is None


@pytest.mark.parametrize(
    "changes",
    [
        {"run_id": "bad"},
        {"plan_id": "f" * 63},
        {"partition_id": None},
        {"source_version": ""},
        {"source_identity": "z" * 64},
        {"context_id": "bad"},
        {"backend": "cuda"},
    ],
)
def test_worker_identity_fields_are_validated(changes):
    with pytest.raises(ValueError):
        replace(TaskIdentity.from_plan(PLAN, 0, RUN), **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"task": None},
        {"attempt": True},
        {"attempt": 0},
        {"attempt": 11},
        {"records_seen": -1},
        {"state_words": []},
        {"state_words": (True,) * 8},
        {"retryable": 1},
        {"status": "PARTIAL"},
        {"reason": "private body text"},
        {"retryable": True},
        {"state_words": ()},
    ],
)
def test_invalid_complete_envelopes_fail(changes):
    result, _ = completed()
    with pytest.raises(ValueError):
        replace(result, **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"state_words": (1,)},
        {"reason": None},
        {"reason": "private mail text"},
        {"retryable": True},
    ],
)
def test_failure_cannot_claim_state_or_retry_permanent_source_error(changes):
    result = WorkerResult(
        TaskIdentity.from_plan(PLAN, 0, RUN),
        1,
        "FAILED",
        (),
        0,
        "ENRON_PERMISSION_DENIED",
    )
    with pytest.raises(ValueError):
        replace(result, **changes)


@pytest.mark.parametrize(
    "field,value",
    [
        ("run_id", "b" * 32),
        ("plan_id", "f" * 64),
        ("partition_id", "f" * 64),
        ("source_version", "v2"),
        ("source_identity", "f" * 64),
        ("context_id", "f" * 64),
        ("backend", "cpu"),
    ],
)
def test_mixed_run_source_partition_or_context_never_contributes(field, value):
    result, _ = completed()
    result = replace(result, task=replace(result.task, **{field: value}))
    with pytest.raises(ValueError):
        result.validate(PLAN, RUN)


def test_wrong_count_start_progress_attempt_and_wire_state_are_rejected():
    plan = replace(PLAN, context=replace(CONTEXT, mode=Mode.ORDERED))
    result, _ = completed(plan, 1)
    for changes in (
        {"records_seen": 2},
        {"records_seen": 0},
        {"attempt": 3},
        {"state_words": (9, *result.state_words[1:])},
        {"state_words": (*result.state_words[:2], 0, *result.state_words[3:])},
        {"state_words": (*result.state_words[:3], 0, *result.state_words[4:])},
    ):
        with pytest.raises(ValueError):
            replace(result, **changes).validate(plan, RUN)


@pytest.mark.parametrize(
    "mutation",
    ["version", "extra", "task-fields", "state-type", "noncanonical-int", "state-int"],
)
def test_worker_wire_protocol_is_strict(mutation):
    result, _ = completed()
    document = json.loads(result.to_bytes())
    if mutation == "version":
        document["version"] = True
    elif mutation == "extra":
        document["extra"] = 1
    elif mutation == "task-fields":
        document["task"]["extra"] = 1
    elif mutation == "state-type":
        document["state_words"] = None
    elif mutation == "noncanonical-int":
        document["attempt"] = "01"
    else:
        document["state_words"][0] = 1
    with pytest.raises(ValueError):
        WorkerResult.from_bytes(json.dumps(document).encode())


def test_worker_metadata_size_and_duplicate_keys_are_bounded():
    result, _ = completed()
    with pytest.raises(ValueError, match="Duplicate"):
        WorkerResult.from_bytes(b'{"version":1,"version":1}')
    with pytest.raises(ValueError, match="metadata limit"):
        WorkerResult.from_bytes(b" " * (MAX_PLAN_BYTES + 1))
    huge = replace(
        result, task=replace(result.task, source_version="x" * MAX_PLAN_BYTES)
    )
    with pytest.raises(ValueError, match="metadata limit"):
        huge.to_bytes()
