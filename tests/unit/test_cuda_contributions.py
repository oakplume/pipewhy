from array import array
import builtins
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import blake2b, sha256
from importlib import import_module
import json
from pathlib import Path
from types import SimpleNamespace
import warnings

import numpy as np
import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.model.cuda import CudaAvailability
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.scalars import MISSING

FIXTURES = Path(__file__).parents[1] / "fixtures"
GOLDEN = json.loads((FIXTURES / "fingerprint_v1.json").read_bytes())


@pytest.fixture(autouse=True)
def clear_runtime_cache():
    backend._runtime.cache_clear()
    yield
    backend._runtime.cache_clear()


@pytest.fixture(
    params=["record_contributions_from_host", "fingerprint_batch_from_host"]
)
def host_operation(request):
    return getattr(backend, request.param)


def single_batch(context):
    record = encode_record([(0, bytes(range(256))), (1, 2**64 - 1)])
    return RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
    )


@pytest.mark.parametrize("ordered", [False, True])
@pytest.mark.parametrize("threads", [1, 2, 4, 128])
@pytest.mark.parametrize("case", GOLDEN["records"], ids=lambda case: case["name"])
def test_simulated_kernel_and_transfer_receipts_match_portable_vectors(
    simulation, ordered, threads, case, monkeypatch
):
    context = FingerprintContext(
        GOLDEN["schema_id"],
        GOLDEN["profile_id"],
        Mode.ORDERED if ordered else Mode.MULTISET,
    )
    words = array("Q", map(int, case["words"]))
    batch = RecordBatch(
        context.profile_id, words, array("Q", [0]), array("Q", [len(words)])
    )
    start = int(case["ordered_position"]) if ordered else 0
    uploads = []
    original = simulation.cuda.to_device

    def upload(value):
        uploads.append(value.nbytes)
        return original(value)

    monkeypatch.setattr(simulation.cuda, "to_device", upload)
    result = backend.record_contributions_from_host(
        batch, context, start=start, threads=threads
    )
    actual = sum(int(word) << (64 * limb) for limb, word in enumerate(result.value))
    assert actual == int(
        case["ordered_contribution"] if ordered else case["multiset_contribution"]
    )
    assert len(uploads) == 5
    assert result.transfers == backend.TransferCounts(
        sum(uploads), 32, sum(uploads) + 32
    )


@pytest.mark.parametrize("mode", list(Mode))
def test_numpy_word_pools_preserve_slices_duplicate_rows_and_global_positions(
    simulation, mode
):
    context = FingerprintContext(sha256(b"CUDA key/bytes").hexdigest(), mode=mode)
    original = single_batch(context)
    pool = np.array([999, *original.words, 888], dtype=np.uint64)
    batch = RecordBatch(
        context.profile_id,
        pool,
        array("Q", [1, 1]),
        array("Q", [len(original.words)] * 2),
    )
    start = 2**64 - 3 if mode is Mode.ORDERED else 0
    result = backend.record_contributions_from_host(
        batch, context, start=start, threads=2
    )
    expected = []
    for row in range(2):
        message = (
            context.header
            + ((start + row).to_bytes(8, "little") if mode is Mode.ORDERED else b"")
            + original.words.tobytes()
        )
        digest = blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest()
        expected.extend(
            int.from_bytes(digest[offset : offset + 8], "little")
            for offset in range(0, 32, 8)
        )
    assert result.value.tolist() == expected
    assert result.transfers.device_to_host_bytes == 64


def test_empty_explicit_gpu_call_checks_runtime_and_reports_only_context_uploads(
    simulation,
):
    context = FingerprintContext(sha256(b"empty CUDA").hexdigest())
    empty = array("Q")
    result = backend.record_contributions_from_host(
        RecordBatch(context.profile_id, empty, empty, empty), context
    )
    assert result.value.tolist() == []
    assert result.transfers == backend.TransferCounts(
        len(context.header) + 64, 0, len(context.header) + 64
    )


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_all_scalar_types_and_profile_identity_match_reference(
    simulation, profile, mode
):
    context = FingerprintContext(
        sha256(b"GPU typed fields").hexdigest(), profile.identity, mode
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
    result = backend.record_contributions_from_host(
        batch, context, start=start, threads=2
    )
    message = (
        context.header
        + (start.to_bytes(8, "little") if mode is Mode.ORDERED else b"")
        + record.words.tobytes()
    )
    assert (
        result.value.tobytes()
        == blake2b(message, digest_size=32, person=b"PipeWhyRecordV1").digest()
    )


def test_only_known_low_occupancy_warning_is_filtered(simulation, monkeypatch):
    class Kernel:
        def __getitem__(self, configuration):
            launch = simulation.kernel[configuration]

            def noisy(*arguments):
                warnings.warn(
                    "\x1b[1mGrid size 1 will likely result in GPU under-utilization due to low occupancy.\x1b[0m",
                    simulation.performance_warning,
                )
                warnings.warn("unrelated CUDA diagnostic", RuntimeWarning)
                launch(*arguments)

            return noisy

    monkeypatch.setattr(
        backend, "_runtime", lambda: simulation._replace(kernel=Kernel())
    )
    context = FingerprintContext(sha256(b"diagnostic handling").hexdigest())
    with pytest.warns(RuntimeWarning, match="unrelated CUDA diagnostic") as diagnostics:
        result = backend.record_contributions_from_host(
            single_batch(context), context, threads=2
        )
    assert len(diagnostics) == 1 and len(result.value) == 4


@pytest.mark.parametrize(
    "change,error,message",
    [
        ({"threads": True}, ValueError, "threads"),
        ({"threads": 3}, ValueError, "threads"),
        ({"threads": 512}, ValueError, "threads"),
        ({"record_limit": 0}, ValueError, "positive"),
        ({"word_limit": 0}, ValueError, "positive"),
        ({"word_limit": 1}, ValueError, "limits"),
        ({"start": True}, ValueError, "start"),
        ({"start": 1}, ValueError, "start"),
    ],
)
def test_invalid_options_never_load_cuda(
    monkeypatch, change, error, message, host_operation
):
    def forbidden():
        raise AssertionError("Invalid input entered CUDA")

    monkeypatch.setattr(backend, "_runtime", forbidden)
    context = FingerprintContext(sha256(b"validation").hexdigest())
    with pytest.raises(error, match=message):
        host_operation(single_batch(context), context, **change)


@pytest.mark.parametrize(
    "kind,error",
    [
        ("profile", ValueError),
        ("bounds", ValueError),
        ("header", ValueError),
        ("record-limit", ValueError),
        ("ordered-overflow", OverflowError),
    ],
)
def test_bad_frames_profile_and_context_fail_before_runtime(
    monkeypatch, kind, error, host_operation
):
    def forbidden():
        raise AssertionError("Invalid frame entered CUDA")

    monkeypatch.setattr(backend, "_runtime", forbidden)
    context = FingerprintContext(sha256(b"validation").hexdigest())
    batch = single_batch(context)
    options = {}
    if kind == "profile":
        batch = batch._replace(profile_id="0" * 64)
    elif kind == "bounds":
        batch = batch._replace(offsets=array("Q", [2**64 - 1]))
    elif kind == "header":
        batch = batch._replace(words=array("Q", [9]), lengths=array("Q", [1]))
    elif kind == "record-limit":
        batch = batch._replace(
            offsets=array("Q", [0, 0]), lengths=array("Q", [len(batch.words)] * 2)
        )
        options["record_limit"] = 1
    else:
        context = replace(context, mode=Mode.ORDERED)
        options["start"] = 2**64 - 1
    with pytest.raises(error):
        host_operation(batch, context, **options)


@pytest.mark.parametrize("kind,malformed", [("batch", ()), ("context", None)])
def test_wrong_boundary_types_fail_before_loading_optional_runtime(
    monkeypatch, kind, malformed, host_operation
):
    def forbidden():
        raise AssertionError("Malformed boundary entered CUDA")

    monkeypatch.setattr(backend, "_runtime", forbidden)
    context = FingerprintContext(sha256(b"boundary").hexdigest())
    with pytest.raises(TypeError):
        if kind == "batch":
            host_operation(malformed, context)
        else:
            host_operation(single_batch(context), malformed)


@pytest.mark.parametrize(
    "stage", ["upload", "allocation", "launch", "synchronize", "download"]
)
def test_native_stage_failures_do_not_return_partial_contributions(
    simulation, monkeypatch, stage, host_operation
):
    failure = (
        MemoryError("device allocation failed")
        if stage == "allocation"
        else RuntimeError(stage + " failed")
    )

    def broken(*arguments, **keywords):
        raise failure

    if stage == "upload":
        monkeypatch.setattr(simulation.cuda, "to_device", broken)
    elif stage == "allocation":
        monkeypatch.setattr(simulation.cuda, "device_array", broken)
    elif stage == "synchronize":
        monkeypatch.setattr(simulation.cuda, "synchronize", broken)
    else:

        class Kernel:
            def __getitem__(self, configuration):
                def launch(*arguments):
                    if stage == "download":
                        monkeypatch.setattr(arguments[-1], "copy_to_host", broken)
                    else:
                        raise failure

                return launch

        monkeypatch.setattr(
            backend, "_runtime", lambda: simulation._replace(kernel=Kernel())
        )
    context = FingerprintContext(sha256(b"failures").hexdigest())
    with pytest.raises(RuntimeError, match="CUDA .* execution failed") as caught:
        host_operation(single_batch(context), context, threads=2)
    assert caught.value.__cause__ is failure


def test_public_runtime_refuses_simulation_instead_of_claiming_a_gpu():
    with pytest.raises(RuntimeError, match="refuses CUDA simulation"):
        backend._runtime()


@pytest.mark.parametrize(
    "package", ["numpy", "numba_cuda", "numba", "unexpected_transitive"]
)
def test_missing_runtime_dependency_is_actionable(monkeypatch, package):
    original = builtins.__import__

    def missing(name, *arguments, **keywords):
        if name in ("numpy", "numba_cuda", "numba.core.errors"):
            raise ModuleNotFoundError("missing " + package, name=package)
        return original(name, *arguments, **keywords)

    monkeypatch.setattr(builtins, "__import__", missing)
    with pytest.raises(ImportError) as caught:
        backend._runtime()
    assert ("pipewhy[cuda]" in str(caught.value)) == (
        package != "unexpected_transitive"
    )


@pytest.mark.parametrize(
    "package,version", [("numpy", "2.5.4"), ("numba_cuda", "0.31.0")]
)
def test_unsupported_compiler_profile_fails_before_driver_queries(
    monkeypatch, package, version
):
    loaded = import_module(package)
    monkeypatch.setattr(loaded, "__version__", version)
    with pytest.raises(RuntimeError, match="qualified"):
        backend._runtime()


def test_driver_unavailability_retains_reason_and_diagnostic(monkeypatch):
    numba = import_module("numba")
    monkeypatch.setattr(numba.config, "ENABLE_CUDASIM", 0)
    monkeypatch.setattr(
        backend,
        "cuda_availability",
        lambda: CudaAvailability(False, "NO_DEVICE", 0, 12070, "no devices"),
    )
    with pytest.raises(RuntimeError, match="NO_DEVICE: no devices"):
        backend._runtime()


@pytest.mark.parametrize("failure", [None, "unavailable", "compile"])
def test_runtime_initialization_validates_compiler_and_expected_failure_classes(
    monkeypatch, failure
):
    numba = import_module("numba")
    cuda = import_module("numba.cuda")
    original_import = backend.import_module

    def sdk_import(name):
        if name == "numba.cuda.cudadrv.error":
            return SimpleNamespace(
                CudaDriverError=OSError, CudaSupportError=ImportError
            )
        return original_import(name)

    monkeypatch.setattr(backend, "import_module", sdk_import)
    monkeypatch.setattr(numba.config, "ENABLE_CUDASIM", 0)
    monkeypatch.setattr(
        backend,
        "cuda_availability",
        lambda: CudaAvailability(True, "AVAILABLE", 1, 12070, None),
    )
    monkeypatch.setattr(cuda, "is_available", lambda: failure != "unavailable")

    class Kernel:
        def __getitem__(self, configuration):
            return lambda *arguments: None

    kernel = Kernel()

    def compile(*arguments):
        if failure == "compile":
            raise RuntimeError("compiler failed")
        return kernel, kernel

    monkeypatch.setattr(backend, "compile_kernels", compile)
    if failure:
        with pytest.raises(RuntimeError, match="initialization failed"):
            backend._runtime()
    else:
        runtime = backend._runtime()
        assert runtime.numpy is np and runtime.cuda is cuda and runtime.kernel is kernel
        assert all(issubclass(error, Exception) for error in runtime.errors)
