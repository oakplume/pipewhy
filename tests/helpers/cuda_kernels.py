from importlib import import_module

import numpy as np
import pytest

from pipewhy.fingerprint import cuda as backend
from pipewhy.fingerprint._cuda_kernels import compile_kernels


@pytest.fixture
def simulation(monkeypatch):
    numba = import_module("numba")
    assert getattr(numba.config, "ENABLE_CUDASIM") == 1
    cuda = import_module("numba.cuda")
    register = getattr(import_module("numba.cuda.extending"), "register_jitable")
    kernel, reduction = compile_kernels(cuda, np, numba.uint64, register)
    errors = import_module("numba.core.errors")
    runtime = backend._Runtime(
        np,
        cuda,
        kernel,
        reduction,
        (RuntimeError, MemoryError, errors.NumbaError),
        errors.NumbaPerformanceWarning,
    )
    monkeypatch.setattr(backend, "_runtime", lambda: runtime)
    return runtime
