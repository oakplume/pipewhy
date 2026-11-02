"""Pickleable process fault probes over synthetic Enron shards."""

import os
from pathlib import Path
from time import sleep

from pipewhy.execution import WorkerResult, execute_partition


def crash_first_attempt(
    directory: str | Path,
    cache: str | Path,
    run_id: str,
    index: int,
    *,
    attempt: int = 1,
) -> WorkerResult:
    if index == 0 and attempt == 1:
        os._exit(17)
    return execute_partition(directory, cache, run_id, index, attempt=attempt)


def hang_worker(
    directory: str | Path,
    cache: str | Path,
    run_id: str,
    index: int,
    *,
    attempt: int = 1,
) -> WorkerResult:
    (Path(cache) / f"started-{run_id}-{index}-{attempt}").write_text("ready")
    sleep(60)
    raise RuntimeError("Supervisor failed to terminate a hung worker")
