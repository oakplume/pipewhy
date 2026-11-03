import os
import ctypes
from contextlib import nullcontext
from pathlib import Path
import sys
from time import monotonic
from time import sleep
import json
import subprocess
from typing import cast

import pytest

from pipewhy.execution._windows_job import run_windows_worker
from pipewhy.execution._worker_errors import WorkerLimitError
import pipewhy.execution._windows_job as windows_job


def environment():
    return {
        key: os.environ[key]
        for key in ("SystemRoot", "TEMP", "TMP")
        if key in os.environ
    }


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object acceptance")
def test_worker_runs_inside_memory_limit():
    run_windows_worker(
        [sys.executable, "-I", "-c", "x=bytearray(16*1024*1024)"],
        memory_bytes=128 * 1024 * 1024,
        timeout_ms=10000,
        environment=environment(),
    )


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object acceptance")
def test_worker_allocation_over_limit_is_a_failure():
    code = "import sys\ntry:\n bytearray(512*1024*1024)\nexcept MemoryError:\n sys.exit(23)\nsys.exit(0)"
    with pytest.raises(WorkerLimitError, match="WORKER_FAILED"):
        run_windows_worker(
            [sys.executable, "-I", "-c", code],
            memory_bytes=128 * 1024 * 1024,
            timeout_ms=10000,
            environment=environment(),
        )


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object acceptance")
def test_timeout_terminates_the_worker():
    started = monotonic()
    with pytest.raises(WorkerLimitError, match="WORKER_TIMEOUT"):
        run_windows_worker(
            [sys.executable, "-I", "-c", "import time;time.sleep(30)"],
            memory_bytes=128 * 1024 * 1024,
            timeout_ms=100,
            environment=environment(),
        )
    assert monotonic() - started < 5


def test_timeout_terminates_worker_descendant(tmp_path):
    if sys.platform != "win32":
        pytest.skip("Windows Job Object acceptance")
    import _winapi
    from ctypes import wintypes

    marker = tmp_path / "descendant.pid"
    code = (
        "import pathlib,subprocess,sys,time; "
        "p=subprocess.Popen([sys.executable,'-I','-c','import time;time.sleep(30)']); "
        "pathlib.Path(sys.argv[1]).write_text(str(p.pid)); time.sleep(30)"
    )
    with pytest.raises(WorkerLimitError, match="WORKER_TIMEOUT"):
        run_windows_worker(
            [sys.executable, "-I", "-c", code, str(marker)],
            memory_bytes=256 * 1024 * 1024,
            timeout_ms=1500,
            environment=environment(),
        )
    pid = int(marker.read_text())
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    handle = kernel.OpenProcess(0x00100000, False, pid)
    if handle:
        try:
            assert _winapi.WaitForSingleObject(handle, 5000) == _winapi.WAIT_OBJECT_0
        finally:
            _winapi.CloseHandle(handle)
    else:
        assert ctypes.get_last_error() == 87


def test_parent_crash_closes_job_and_terminates_worker_tree(tmp_path):
    if sys.platform != "win32":
        pytest.skip("Windows Job Object acceptance")
    import _winapi
    from ctypes import wintypes

    marker = tmp_path / "worker-tree.json"
    child = (
        "import json,os,pathlib,subprocess,sys,time; "
        "p=subprocess.Popen([sys.executable,'-I','-c','import time;time.sleep(30)']); "
        "pathlib.Path(sys.argv[1]).write_text(json.dumps([os.getpid(),p.pid])); time.sleep(30)"
    )
    source_root = Path(__file__).parents[2] / "src"
    owner = (
        "import os,sys; sys.path.insert(0,sys.argv[1]); "
        "from pipewhy.execution._windows_job import run_windows_worker; "
        "env={k:os.environ[k] for k in ('SystemRoot','TEMP','TMP') if k in os.environ}; "
        "run_windows_worker([sys.executable,'-I','-c',sys.argv[2],sys.argv[3]],memory_bytes=268435456,timeout_ms=20000,environment=env)"
    )
    process = subprocess.Popen(
        [sys.executable, "-I", "-c", owner, str(source_root), child, str(marker)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = monotonic() + 10
        pids = None
        while pids is None and process.poll() is None and monotonic() < deadline:
            try:
                pids = json.loads(marker.read_text())
            except OSError, json.JSONDecodeError:
                sleep(0.01)
        assert pids is not None
        process.kill()
        process.wait(timeout=5)
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        for pid in pids:
            handle = kernel.OpenProcess(0x00100000, False, pid)
            if handle:
                try:
                    assert (
                        _winapi.WaitForSingleObject(handle, 5000)
                        == _winapi.WAIT_OBJECT_0
                    )
                finally:
                    _winapi.CloseHandle(handle)
            else:
                assert ctypes.get_last_error() == 87
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object acceptance")
def test_unavailable_executable_fails_closed(tmp_path):
    with pytest.raises(WorkerLimitError, match="WORKER_LAUNCH_FAILED"):
        run_windows_worker(
            [str(tmp_path / "not-present.exe")],
            memory_bytes=128 * 1024 * 1024,
            timeout_ms=10000,
            environment=environment(),
        )


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Job Object acceptance")
@pytest.mark.parametrize(
    "arguments,memory,timeout,env",
    [
        ([], 1, 1, {}),
        (["relative"], 1, 1, {}),
        ([sys.executable], True, 1, {}),
        ([sys.executable], 0, 1, {}),
        ([sys.executable], 1, 0, {}),
        ([sys.executable], 1, 2**32 - 1, {}),
        ([sys.executable], 1, 1, {"a": 3}),
    ],
)
def test_invalid_configuration_is_rejected(arguments, memory, timeout, env):
    with pytest.raises(ValueError):
        run_windows_worker(
            cast(list[str], arguments),
            memory_bytes=cast(int, memory),
            timeout_ms=timeout,
            environment=cast(dict[str, str], env),
        )


def test_platform_guard_rejects_other_systems(monkeypatch):
    monkeypatch.setattr(sys, "platform", "unsupported")
    with pytest.raises(WorkerLimitError, match="WORKER_PLATFORM_UNSUPPORTED"):
        run_windows_worker(
            [str(Path(sys.executable))], memory_bytes=1, timeout_ms=1, environment={}
        )


@pytest.mark.parametrize(
    "failing,reason",
    [
        ("CreateJobObjectW", "WORKER_LIMIT_SETUP_FAILED"),
        ("SetInformationJobObject", "WORKER_LIMIT_SETUP_FAILED"),
        ("AssignProcessToJobObject", "WORKER_LIMIT_SETUP_FAILED"),
        ("AssignProcessCleanup", "WORKER_CLEANUP_FAILED"),
        ("ResumeThread", "WORKER_LAUNCH_FAILED"),
        ("TerminateJobObject", "WORKER_CLEANUP_FAILED"),
        ("QueryInformationJobObject", "WORKER_CLEANUP_FAILED"),
        ("QueryInformationJobDelay", None),
        ("QueryInformationJobStalled", "WORKER_CLEANUP_FAILED"),
    ],
)
def test_os_setup_failure_does_not_run_unrestricted_worker(
    monkeypatch, tmp_path, failing, reason
):
    if sys.platform != "win32":
        pytest.skip("Windows Job Object acceptance")
    real_kernel = ctypes.WinDLL("kernel32", use_last_error=True)

    class ApiFunction:
        def __init__(self, function, failure):
            self.function = function
            self.failure = failure
            self.calls = 0

        def __setattr__(self, name, value):
            if name in ("argtypes", "restype"):
                setattr(self.function, name, value)
            else:
                object.__setattr__(self, name, value)

        def __call__(self, *args):
            self.calls += 1
            if self.failure in ("delay", "stalled"):
                if self.failure == "stalled" or self.calls == 1:
                    args[2]._obj.active_processes = 1
                    return 1
                return self.function(*args)
            return self.failure if self.failure is not None else self.function(*args)

    class Kernel:
        def __init__(self):
            for name in (
                "CreateJobObjectW",
                "SetInformationJobObject",
                "AssignProcessToJobObject",
                "ResumeThread",
                "TerminateJobObject",
                "QueryInformationJobObject",
            ):
                result = 0xFFFFFFFF if name == "ResumeThread" else 0
                selected = (
                    "AssignProcessToJobObject"
                    if failing == "AssignProcessCleanup"
                    else (
                        "QueryInformationJobObject"
                        if failing
                        in ("QueryInformationJobDelay", "QueryInformationJobStalled")
                        else failing
                    )
                )
                failure = result if name == selected else None
                if name == selected and failing == "QueryInformationJobDelay":
                    failure = "delay"
                elif name == selected and failing == "QueryInformationJobStalled":
                    failure = "stalled"
                setattr(
                    self,
                    name,
                    ApiFunction(getattr(real_kernel, name), failure),
                )

    monkeypatch.setattr(ctypes, "WinDLL", lambda *args, **kwargs: Kernel())
    if failing == "QueryInformationJobStalled":
        times = iter((0.0, 6.0))
        monkeypatch.setattr(windows_job, "monotonic", lambda: next(times))
    if failing in ("AssignProcessToJobObject", "AssignProcessCleanup"):
        import _winapi

        terminate = _winapi.TerminateProcess
        wait = _winapi.WaitForSingleObject
        termination_requested = False

        def terminate_during_exit(process, code):
            nonlocal termination_requested
            terminate(process, code)
            termination_requested = True
            raise PermissionError("already terminating")

        def wait_for_exit(process, timeout):
            if (
                failing == "AssignProcessCleanup"
                and termination_requested
                and timeout == 5000
            ):
                return _winapi.WAIT_TIMEOUT
            return wait(process, timeout)

        monkeypatch.setattr(_winapi, "TerminateProcess", terminate_during_exit)
        monkeypatch.setattr(_winapi, "WaitForSingleObject", wait_for_exit)
    marker = tmp_path / "unrestricted-worker-ran"
    code = "from pathlib import Path; import sys; Path(sys.argv[1]).write_text('ran')"
    context = pytest.raises(WorkerLimitError, match=reason) if reason else nullcontext()
    with context:
        run_windows_worker(
            [sys.executable, "-I", "-c", code, str(marker)],
            memory_bytes=128 * 1024 * 1024,
            timeout_ms=10000,
            environment=environment(),
        )
    assert marker.exists() == (
        failing
        in (
            "TerminateJobObject",
            "QueryInformationJobObject",
            "QueryInformationJobDelay",
            "QueryInformationJobStalled",
        )
    )
