"""Explicit host-to-GPU C3 record contributions with payload transfer receipts."""

from array import array
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cache
from importlib import import_module
from types import ModuleType
from typing import Callable, NamedTuple, Protocol
import warnings

from pipewhy.fingerprint._cuda_kernels import compile_kernels
from pipewhy.fingerprint.batches import validated_inputs
from pipewhy.fingerprint.cpu import IV
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState
from pipewhy.model.cuda import cuda_availability
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch, uint64_words, validate_batch_limits


@dataclass(frozen=True)
class TransferCounts:
    host_to_device_bytes: int
    device_to_host_bytes: int
    device_buffer_bytes: int


@dataclass(frozen=True)
class CudaResult[T]:
    value: T
    transfers: TransferCounts


type _RecordLaunch = Callable[
    [object, object, object, object, object, bool, object, object], None
]


class _RecordKernel(Protocol):
    def __getitem__(self, configuration: tuple[int, int]) -> _RecordLaunch: ...


class _ReductionKernel(Protocol):
    def __getitem__(
        self, configuration: tuple[int, int]
    ) -> Callable[[object, object], None]: ...


class _Runtime(NamedTuple):
    numpy: ModuleType
    cuda: ModuleType
    kernel: _RecordKernel
    reduction: _ReductionKernel
    errors: tuple[type[Exception], ...]
    performance_warning: type[Warning]


@cache
def _runtime() -> _Runtime:
    try:
        import numpy as np
        from numba_cuda import __version__ as compiler_version
        from numba.core.errors import NumbaError
    except ModuleNotFoundError as error:
        if error.name not in ("numpy", "numba_cuda", "numba"):
            raise
        raise ImportError("GPU fingerprints require the pipewhy[cuda] extra") from error
    if compiler_version != "0.30.4" or np.__version__ != "2.4.6":
        raise RuntimeError(
            "GPU fingerprints require the qualified Numba-CUDA 0.30.4 / NumPy 2.4.6 profile"
        )
    numba = import_module("numba")
    if bool(getattr(numba.config, "ENABLE_CUDASIM")):
        raise RuntimeError(
            "GPU fingerprint execution refuses CUDA simulation; use explicit unit kernel checks"
        )
    readiness = cuda_availability()
    if not readiness.available:
        raise RuntimeError(
            f"GPU fingerprint driver is unavailable: {readiness.reason}: {readiness.diagnostic}"
        )
    cuda_api = import_module("numba.cuda")
    driver_errors = import_module("numba.cuda.cudadrv.error")
    performance_warning = getattr(
        import_module("numba.cuda.core.errors"), "NumbaPerformanceWarning"
    )
    # CUDA Core uses a versioned binary namespace for its exception base.
    core_error = getattr(import_module("cuda.core._utils.cuda_utils"), "CUDAError")
    errors = (
        RuntimeError,
        MemoryError,
        NumbaError,
        driver_errors.CudaDriverError,
        driver_errors.CudaSupportError,
        core_error,
    )
    try:
        if not cuda_api.is_available():
            raise RuntimeError("CUDA compiler or device is unavailable")
        register = getattr(import_module("numba.cuda.extending"), "register_jitable")
        kernel, reduction = compile_kernels(cuda_api, np, numba.uint64, register)
    except errors as error:
        raise RuntimeError(f"CUDA compiler initialization failed: {error}") from error
    return _Runtime(np, cuda_api, kernel, reduction, errors, performance_warning)


def _threads(value: int) -> None:
    if type(value) is not int or not 1 <= value <= 256 or value & (value - 1):
        raise ValueError("CUDA threads must be a power of two from 1 through 256")


def record_contributions_from_host(
    batch: RecordBatch,
    context: FingerprintContext,
    *,
    start: int = 0,
    threads: int = 128,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> CudaResult[array[int]]:
    """Validate host C2 frames, upload explicitly, execute, synchronize and download.

    Transfers count requested payload bytes, excluding compiler/context overhead and
    private kernel scratch. Host inputs must stay stable until the call completes.
    """
    return _evaluate(
        batch,
        context,
        start=start,
        threads=threads,
        record_limit=record_limit,
        word_limit=word_limit,
        reduce=False,
    )


def fingerprint_batch_from_host(
    batch: RecordBatch,
    context: FingerprintContext,
    *,
    start: int = 0,
    threads: int = 128,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> CudaResult[FingerprintState]:
    """Hash and reduce one bounded host batch on the GPU, downloading only its sum.

    Device buffer bytes include every explicitly allocated intermediate retained
    until synchronization. They exclude compiler/context and private kernel scratch.
    """
    result = _evaluate(
        batch,
        context,
        start=start,
        threads=threads,
        record_limit=record_limit,
        word_limit=word_limit,
        reduce=True,
    )
    total = sum(int(limb) << (64 * index) for index, limb in enumerate(result.value))
    state = FingerprintState(
        context,
        start if context.mode is Mode.ORDERED else NULL_ID,
        len(uint64_words(batch.offsets)),
        total,
    )
    return CudaResult(state, result.transfers)


def fingerprint_batches_from_host(
    batches: Iterable[RecordBatch],
    context: FingerprintContext,
    *,
    start: int = 0,
    threads: int = 128,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> CudaResult[FingerprintState]:
    """Consume one bounded batch at a time and compose its GPU-reduced C3 state.

    Composition uses the canonical host state operator on four limbs per batch.
    Transfer/allocation counts accumulate requests across batches, not peak memory.
    Even an empty stream requires actual CUDA readiness; source errors propagate.
    """
    _threads(threads)
    validate_batch_limits(record_limit, word_limit)
    empty = array("Q")
    validated_inputs(empty, empty, empty, context, start=start)
    _runtime()
    state = FingerprintState.empty(context, start=start)
    transfers = TransferCounts(0, 0, 0)
    for batch in batches:
        position = state.start + state.count if context.mode is Mode.ORDERED else 0
        partial = fingerprint_batch_from_host(
            batch,
            context,
            start=position,
            threads=threads,
            record_limit=record_limit,
            word_limit=word_limit,
        )
        state = state.merge(partial.value)
        transfers = TransferCounts(
            transfers.host_to_device_bytes + partial.transfers.host_to_device_bytes,
            transfers.device_to_host_bytes + partial.transfers.device_to_host_bytes,
            transfers.device_buffer_bytes + partial.transfers.device_buffer_bytes,
        )
    return CudaResult(state, transfers)


def _evaluate(
    batch: RecordBatch,
    context: FingerprintContext,
    *,
    start: int,
    threads: int,
    record_limit: int,
    word_limit: int,
    reduce: bool,
) -> CudaResult[array[int]]:
    _threads(threads)
    validate_batch_limits(record_limit, word_limit)
    if not isinstance(batch, RecordBatch):
        raise TypeError("GPU host hashing requires a C2 RecordBatch")
    if (
        len(uint64_words(batch.words)) > word_limit
        or len(uint64_words(batch.offsets)) > record_limit
    ):
        raise ValueError("GPU batch exceeds the explicit record/word limits")
    pool, offsets, lengths = validated_inputs(
        batch.words, batch.offsets, batch.lengths, context, start=start
    )
    if batch.profile_id != context.profile_id:
        raise ValueError("GPU batch normalization profile is incompatible")
    runtime = _runtime()
    np, cuda_api = runtime.numpy, runtime.cuda
    try:
        arrays = (
            np.frombuffer(context.header, dtype=np.uint8),
            np.frombuffer(pool, dtype=np.uint64),
            np.frombuffer(offsets, dtype=np.uint64),
            np.frombuffer(lengths, dtype=np.uint64),
            np.array(IV, dtype=np.uint64),
        )
        header, words, starts, sizes, iv = [
            cuda_api.to_device(value) for value in arrays
        ]
        output = cuda_api.device_array(len(offsets) * 4, dtype=np.uint64)
        outputs = [output]
        if len(offsets):
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    message=r".*Grid size \d+ will likely result in GPU under-utilization due to low occupancy\..*",
                    category=runtime.performance_warning,
                )
                runtime.kernel[(len(offsets) + threads - 1) // threads, threads](
                    header,
                    words,
                    starts,
                    sizes,
                    np.uint64(start),
                    context.mode is Mode.ORDERED,
                    iv,
                    output,
                )
                reduction_threads = max(2, threads)
                while reduce and len(output) > 4:
                    blocks = (
                        len(output) // 4 + reduction_threads - 1
                    ) // reduction_threads
                    partial = cuda_api.device_array(blocks * 4, dtype=np.uint64)
                    outputs.append(partial)
                    runtime.reduction[blocks, reduction_threads](output, partial)
                    output = partial
        cuda_api.synchronize()
        downloaded = output.copy_to_host()
    except runtime.errors as error:
        cleanup_diagnostic = ""
        # A launch can still be pending when a later allocation fails.
        try:
            cuda_api.synchronize()
        except runtime.errors as cleanup_error:
            cleanup_diagnostic = (
                f"; cleanup synchronization also failed: {cleanup_error}"
            )
            error.add_note(cleanup_diagnostic.removeprefix("; "))
        operation = "fingerprint" if reduce else "record contribution"
        raise RuntimeError(
            f"CUDA {operation} execution failed: {error}{cleanup_diagnostic}"
        ) from error
    result = array("Q")
    result.frombytes(memoryview(downloaded).cast("B"))
    upload_bytes = sum(value.nbytes for value in arrays)
    return CudaResult(
        result,
        TransferCounts(
            upload_bytes,
            len(result) * 8,
            upload_bytes + sum(value.nbytes for value in outputs),
        ),
    )
