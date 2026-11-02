"""Reproducible local release workloads; numeric acceptance limits live separately."""

import argparse
from array import array
from collections.abc import Callable
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from time import perf_counter

from pipewhy.adapters.enron import EnronConfiguration
from pipewhy.cli import main as cli
from pipewhy.cli.bundle import load_capture
from pipewhy.execution import execute_run, prepare_enron_execution, publish_execution
from pipewhy.fingerprint import cpu, cuda
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore

REVISION = "cfc06c758093d90993abce1a43668fb7357258a6"
EXPECTED_WORDS = [
    1,
    0,
    18446744073709551615,
    517401,
    16454447972366591098,
    10864559113830971161,
    16903255492820071920,
    11189408997004145352,
]


def measure[T](function: Callable[[], T]) -> tuple[T, float]:
    started = perf_counter()
    value = function()
    return value, perf_counter() - started


def cuda_stages(
    batch: RecordBatch, context: FingerprintContext, expected: FingerprintState
) -> dict[str, int | float | str]:
    # Preallocation isolates phases; public calls above separately measure the API.
    runtime = cuda._runtime()
    np, api = runtime.numpy, runtime.cuda
    host = (
        np.frombuffer(context.header, dtype=np.uint8),
        np.frombuffer(batch.words, dtype=np.uint64),
        np.frombuffer(batch.offsets, dtype=np.uint64),
        np.frombuffer(batch.lengths, dtype=np.uint64),
        np.array(cpu.IV, dtype=np.uint64),
    )
    started = perf_counter()
    inputs = [api.device_array_like(source) for source in host]
    outputs = [api.device_array(len(host[2]) * 4, dtype=np.uint64)]
    while len(outputs[-1]) > 4:
        blocks = (len(outputs[-1]) // 4 + 127) // 128
        outputs.append(api.device_array(blocks * 4, dtype=np.uint64))
    allocation_seconds = perf_counter() - started
    begin, end = api.event(timing=True), api.event(timing=True)
    begin.record()
    started = perf_counter()
    for source, target in zip(host, inputs, strict=True):
        target.copy_to_device(source)
    upload_host_seconds = perf_counter() - started
    end.record()
    end.synchronize()
    upload_device_ms = api.event_elapsed_time(begin, end)
    begin.record()
    launched = perf_counter()
    runtime.kernel[(len(host[2]) + 127) // 128, 128](
        *inputs[:4], np.uint64(0), False, inputs[4], outputs[0]
    )
    for source, target in zip(outputs[:-1], outputs[1:], strict=True):
        runtime.reduction[len(target) // 4, 128](source, target)
    kernel_launch_seconds = perf_counter() - launched
    end.record()
    _, synchronization_seconds = measure(api.synchronize)
    kernel_device_ms = api.event_elapsed_time(begin, end)
    downloaded = np.empty(4, dtype=np.uint64)
    begin.record()
    _, download_host_seconds = measure(lambda: outputs[-1].copy_to_host(downloaded))
    end.record()
    end.synchronize()
    download_device_ms = api.event_elapsed_time(begin, end)
    total = sum(int(limb) << (64 * index) for index, limb in enumerate(downloaded))
    state = FingerprintState(context, NULL_ID, len(host[2]), total)
    if state != expected:
        raise RuntimeError("Staged CUDA fingerprint differs from the reference")
    return {
        "allocation_host_seconds": allocation_seconds,
        "upload_host_seconds": upload_host_seconds,
        "upload_device_ms": upload_device_ms,
        "kernel_launch_host_seconds": kernel_launch_seconds,
        "kernel_device_ms": kernel_device_ms,
        "synchronization_host_seconds": synchronization_seconds,
        "download_host_seconds": download_host_seconds,
        "download_device_ms": download_device_ms,
        "explicit_device_buffer_bytes": sum(
            item.nbytes for item in (*inputs, *outputs)
        ),
        "notes": "Warm isolated-stage diagnostic using production compiled kernels and identical input. Buffers are preallocated; this is not a trace of production allocation order. CUDA event times are elapsed stream intervals including possible host launch gaps. Host and device timings overlap and must not be summed as a wall-time partition.",
    }


def components() -> dict[str, object]:
    rows = [
        (
            (0, index),
            (1, None if index % 7 == 0 else "e\u0301" * (1 + index % 32)),
            (2, Decimal("1.00") if index % 2 else Decimal("1.0")),
            (3, -0.0 if index % 3 else float("nan")),
            (4, b"\0\xff" * 16),
            (5, datetime(2001, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)),
        )
        for index in range(10000)
    ]
    reports = []
    for profile in Profile:
        context = FingerprintContext(
            sha256(
                b"release components v1: id,text,decimal,float,bytes,UTCdatetime"
            ).hexdigest(),
            profile.identity,
        )
        records, normalization_seconds = measure(
            lambda: [encode_record(row, profile=profile) for row in rows]
        )
        words, offsets, lengths = array("Q"), array("Q"), array("Q")
        for record in records:
            offsets.append(len(words))
            lengths.append(len(record.words))
            words.extend(record.words)
        batch = RecordBatch(profile.identity, words, offsets, lengths)
        if len(words) > 1048576:
            raise RuntimeError("Versioned component workload exceeds its C2 word limit")
        expected, reference_seconds = measure(lambda: fingerprint(records, context))
        first_cpu, cpu_cold_seconds = measure(
            lambda: cpu.fingerprint_batch(
                batch.words, batch.offsets, batch.lengths, context
            )
        )
        if first_cpu != expected:
            raise RuntimeError("CPU first-call fingerprint differs from the reference")
        warm_cpu = []
        for _ in range(3):
            value, seconds = measure(
                lambda: cpu.fingerprint_batch(
                    batch.words, batch.offsets, batch.lengths, context
                )
            )
            if value != expected:
                raise RuntimeError("CPU warm fingerprint differs from the reference")
            warm_cpu.append(seconds)
        first_gpu, gpu_cold_seconds = measure(
            lambda: cuda.fingerprint_batch_from_host(batch, context)
        )
        if first_gpu.value != expected:
            raise RuntimeError("CUDA first-call fingerprint differs from the reference")
        warm_gpu = []
        for _ in range(3):
            value, seconds = measure(
                lambda: cuda.fingerprint_batch_from_host(batch, context)
            )
            if value.value != expected or value.transfers != first_gpu.transfers:
                raise RuntimeError(
                    "CUDA warm fingerprint or transfer accounting differs"
                )
            warm_gpu.append(seconds)
        stages = cuda_stages(batch, context, expected)
        reports.append(
            {
                "profile": profile.value,
                "context_id": context.identity,
                "records": 10000,
                "c2_bytes": len(words) * 8,
                "normalization_seconds": normalization_seconds,
                "reference_seconds": reference_seconds,
                "cpu_first_call_seconds": cpu_cold_seconds,
                "cpu_warm_seconds": warm_cpu,
                "cuda_first_call_seconds": gpu_cold_seconds,
                "cuda_warm_seconds": warm_gpu,
                "host_to_device_bytes": first_gpu.transfers.host_to_device_bytes,
                "device_to_host_bytes": first_gpu.transfers.device_to_host_bytes,
                "explicit_device_buffer_bytes": first_gpu.transfers.device_buffer_bytes,
                "cuda_stages": stages,
                "fingerprint_words": list(expected.words),
            }
        )
    result = {
        "format": "pipewhy.component-calibration",
        "version": 1,
        "workload": "mixed-10000-v1",
        "reports": reports,
        "limits_frozen": False,
        "notes": [
            "First-call timing includes compilation/runtime initialization only on the first profile in this process; the second profile reuses the initialized runtime.",
            "Warm API times include validation, allocation, copies and synchronized compute; they are not isolated kernel timings.",
            "These measurements do not establish native instruction coverage or adversarial integrity guarantees.",
        ],
    }
    return result


def full_pipeline(area: Path) -> dict[str, object]:
    root = Path.cwd()
    area = area.resolve()
    area.mkdir(parents=True, exist_ok=True)
    cache = root / ".artifacts/enron/source"
    started = perf_counter()
    prepared, planning_seconds = measure(
        lambda: prepare_enron_execution(
            EnronConfiguration(cache, REVISION, offline=True),
            area / "plans",
            backend="cpu",
            workers=3,
            batch_size=128,
        )
    )
    outcome, execution_seconds = measure(
        lambda: execute_run(prepared.directory, cache, area / "runs")
    )
    if not outcome.report.complete or outcome.report.accepted_records != 517401:
        raise RuntimeError("Full Enron trial did not complete exactly517401 records")
    if outcome.report.state is None:
        raise RuntimeError("Full Enron trial lacks a complete fingerprint")
    if list(outcome.report.state.words) != EXPECTED_WORDS:
        raise RuntimeError("Full Enron fingerprint differs from its independent oracle")
    store = LocalSnapshotStore(area / "snapshots")
    snapshot, publication_seconds = measure(
        lambda: publish_execution(outcome.directory, prepared.directory, store)
    )
    bundle, reopen_seconds = measure(
        lambda: load_capture(store.open(snapshot.metadata.snapshot_id))
    )
    if (
        bundle.index.graph.context.coverage != "UNKNOWN"
        or snapshot.arrays["record_words"]
    ):
        raise RuntimeError(
            "Benchmark capture lineage or value-retention policy differs"
        )
    commands = []
    for name, arguments, expected_exit in (
        (
            "integrity",
            [
                "report",
                "integrity",
                snapshot.metadata.snapshot_id,
                snapshot.metadata.snapshot_id,
            ],
            0,
        ),
        ("snapshot-export", ["export", "snapshot", snapshot.metadata.snapshot_id], 0),
        (
            "lineage-export",
            ["export", "lineage", snapshot.metadata.snapshot_id, "--artifact-id", "1"],
            4,
        ),
    ):
        stdout, stderr = StringIO(), StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            exit_code, seconds = measure(
                lambda: cli(
                    [*arguments, "--store", str(store.root), "--format", "json"]
                )
            )
        if exit_code != expected_exit or stderr.getvalue():
            raise RuntimeError("Benchmark report/export failed")
        document = json.loads(stdout.getvalue())
        if name == "lineage-export":
            if "UPSTREAM_LINEAGE_NOT_PROVIDED" not in json.dumps(document):
                raise RuntimeError("Lineage export lacks its explicit unknown reason")
        commands.append(
            {
                "command": name,
                "seconds": seconds,
                "exit_code": exit_code,
                "json_bytes": len(stdout.getvalue().encode()),
            }
        )
    result = {
        "format": "pipewhy.pipeline-calibration",
        "version": 1,
        "workload": "enron-full-local-cpu3-v1",
        "source_revision": REVISION,
        "plan_id": prepared.plan.identity,
        "snapshot_id": snapshot.metadata.snapshot_id,
        "records": 517401,
        "planning_seconds": planning_seconds,
        "execution_seconds": execution_seconds,
        "publication_seconds": publication_seconds,
        "reopen_seconds": reopen_seconds,
        "commands": commands,
        "pipeline_seconds": perf_counter() - started,
        "fingerprint_words": EXPECTED_WORDS,
        "limits_frozen": False,
        "notes": [
            "Three newly spawned worker processes per trial; each initializes its own native CPU runtime.",
            "Offline verified source cache; OS file caches are not flushed.",
            "The pipeline total includes planning, execution, publication, reopening and these three in-process CLI commands; external interpreter startup is measured by the enclosing job harness.",
        ],
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=("components", "pipeline"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--area", type=Path)
    options = parser.parse_args()
    if options.workload == "pipeline" and options.area is None:
        parser.error("pipeline requires --area for its new run/snapshot directories")
    if options.workload == "components" and options.area is not None:
        parser.error("--area applies only to the pipeline workload")
    result = (
        components()
        if options.workload == "components"
        else full_pipeline(options.area)
    )
    options.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps({"workload": result["workload"], "parity": "passed"}), flush=True)


if __name__ == "__main__":
    main()
