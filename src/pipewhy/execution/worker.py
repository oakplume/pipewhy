"""One process-local Enron partition, returning only a validated compact result."""

from collections.abc import Generator
from contextlib import closing
from pathlib import Path

from pipewhy.adapters.enron import PinnedSource, SourceManifest, iter_shard_batches
from pipewhy.adapters.enron.reader import EnronReadError
from pipewhy.adapters.local.records import encoded_records
from pipewhy.execution.enron import _validate_source
from pipewhy.execution.results import TaskIdentity, WorkerResult
from pipewhy.execution.store import load_plan, load_source
from pipewhy.fingerprint import cpu
from pipewhy.fingerprint.records import Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.normalize.batches import RecordBatch


def execute_partition(
    directory: str | Path,
    cache: str | Path,
    run_id: str,
    index: int,
    *,
    attempt: int = 1,
) -> WorkerResult:
    """Execute an assigned shard without network, journal writes or C5 publication.

    Input/protocol errors raise before work. Expected processing/source failures
    become explicit failed envelopes, never successful empty or partial states.
    """
    plan = load_plan(directory)
    task = TaskIdentity.from_plan(plan, index, run_id)
    if type(attempt) is not int or not 1 <= attempt <= plan.max_attempts:
        raise ValueError("Worker attempt is outside the planned budget")
    manifest = SourceManifest.from_bytes(load_source(directory))
    profile = _validate_source(plan, manifest)
    source = PinnedSource(Path(cache) / manifest.revision, manifest)
    partition = plan.partitions[index]
    seen = 0

    def tracked(batches: Generator[RecordBatch]) -> Generator[RecordBatch]:
        nonlocal seen
        for batch in batches:
            seen += len(memoryview(batch.offsets))
            yield batch

    batches = iter_shard_batches(
        source,
        index,
        partition.count,
        profile=profile,
        batch_size=plan.batch_size,
    )
    start = partition.start if plan.context.mode is Mode.ORDERED else 0
    try:
        with closing(batches):
            observed = tracked(batches)
            state = (
                cpu.fingerprint_batches(observed, plan.context, start=start)
                if plan.backend == "cpu"
                else fingerprint(encoded_records(observed), plan.context, start=start)
            )
    except EnronReadError as error:
        result = WorkerResult(
            task, attempt, "FAILED", (), error.records_seen, error.reason
        )
    except (
        OSError,
        ImportError,
        RuntimeError,
        TypeError,
        ValueError,
        OverflowError,
        MemoryError,
    ) as error:
        # Values/tracebacks can contain mail text. Persist only the failure kind.
        reason = (
            "WORKER_RESOURCE_EXHAUSTED"
            if isinstance(error, MemoryError)
            else "WORKER_PROCESSING_FAILED"
        )
        result = WorkerResult(task, attempt, "FAILED", (), seen, reason)
    else:
        result = WorkerResult(task, attempt, "COMPLETE", tuple(state.words), seen)
    result.validate(plan, run_id)
    return result
