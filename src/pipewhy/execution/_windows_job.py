"""Launch one Windows worker under an OS-enforced job memory limit."""

import ctypes
from ctypes import wintypes
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep

from pipewhy.execution._worker_errors import WorkerLimitError


class _BasicLimits(ctypes.Structure):
    _fields_ = [
        ("process_time", ctypes.c_longlong),
        ("job_time", ctypes.c_longlong),
        ("flags", wintypes.DWORD),
        ("working_set_min", ctypes.c_size_t),
        ("working_set_max", ctypes.c_size_t),
        ("active_processes", wintypes.DWORD),
        ("affinity", ctypes.c_size_t),
        ("priority", wintypes.DWORD),
        ("scheduling", wintypes.DWORD),
    ]


class _IoCounters(ctypes.Structure):
    _fields_ = [
        (name, ctypes.c_uint64)
        for name in (
            "read_ops",
            "write_ops",
            "other_ops",
            "read_bytes",
            "write_bytes",
            "other_bytes",
        )
    ]


class _ExtendedLimits(ctypes.Structure):
    _fields_ = [
        ("basic", _BasicLimits),
        ("io", _IoCounters),
        ("process_memory", ctypes.c_size_t),
        ("job_memory", ctypes.c_size_t),
        ("peak_process", ctypes.c_size_t),
        ("peak_job", ctypes.c_size_t),
    ]


class _Accounting(ctypes.Structure):
    _fields_ = [
        ("user_time", ctypes.c_longlong),
        ("kernel_time", ctypes.c_longlong),
        ("period_user_time", ctypes.c_longlong),
        ("period_kernel_time", ctypes.c_longlong),
        ("page_faults", wintypes.DWORD),
        ("total_processes", wintypes.DWORD),
        ("active_processes", wintypes.DWORD),
        ("terminated_processes", wintypes.DWORD),
    ]


def run_windows_worker(
    arguments: list[str],
    *,
    memory_bytes: int,
    timeout_ms: int,
    environment: dict[str, str],
) -> None:
    if sys.platform != "win32":
        raise WorkerLimitError("WORKER_PLATFORM_UNSUPPORTED")
    if (
        type(arguments) is not list
        or not arguments
        or any(type(argument) is not str for argument in arguments)
        or not Path(arguments[0]).is_absolute()
        or type(memory_bytes) is not int
        or not 1 <= memory_bytes <= 2**63 - 1
        or type(timeout_ms) is not int
        or not 1 <= timeout_ms < 2**32 - 1
        or type(environment) is not dict
        or any(
            type(key) is not str or type(value) is not str
            for key, value in environment.items()
        )
    ):
        raise ValueError("Invalid Windows worker configuration")

    import _winapi

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    ]
    kernel.SetInformationJobObject.restype = wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel.ResumeThread.argtypes = [wintypes.HANDLE]
    kernel.ResumeThread.restype = wintypes.DWORD
    kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel.TerminateJobObject.restype = wintypes.BOOL
    kernel.QueryInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.c_void_p,
    ]
    kernel.QueryInformationJobObject.restype = wintypes.BOOL
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise WorkerLimitError("WORKER_LIMIT_SETUP_FAILED")
    process = thread = None
    assigned = False
    try:
        limits = _ExtendedLimits()
        limits.basic.flags = 0x2000 | 0x100 | 0x200
        limits.process_memory = limits.job_memory = memory_bytes
        if not kernel.SetInformationJobObject(
            job, 9, ctypes.byref(limits), ctypes.sizeof(limits)
        ):
            raise WorkerLimitError("WORKER_LIMIT_SETUP_FAILED")
        try:
            process, thread, _, _ = _winapi.CreateProcess(
                None,
                subprocess.list2cmdline(arguments),
                None,
                None,
                False,
                0x4 | 0x08000000,
                environment,
                None,
                subprocess.STARTUPINFO(),
            )
        except OSError:
            raise WorkerLimitError("WORKER_LAUNCH_FAILED") from None
        if not kernel.AssignProcessToJobObject(job, process):
            raise WorkerLimitError("WORKER_LIMIT_SETUP_FAILED")
        assigned = True
        if kernel.ResumeThread(thread) == 0xFFFFFFFF:
            raise WorkerLimitError("WORKER_LAUNCH_FAILED")
        if _winapi.WaitForSingleObject(process, timeout_ms) != _winapi.WAIT_OBJECT_0:
            raise WorkerLimitError("WORKER_TIMEOUT")
        if _winapi.GetExitCodeProcess(process) != 0:
            raise WorkerLimitError("WORKER_FAILED")
    finally:
        cleanup_failed = False
        try:
            try:
                if assigned:
                    if not kernel.TerminateJobObject(job, 1):
                        cleanup_failed = True
                    else:
                        deadline = monotonic() + 5
                        accounting = _Accounting()
                        while True:
                            if not kernel.QueryInformationJobObject(
                                job,
                                1,
                                ctypes.byref(accounting),
                                ctypes.sizeof(accounting),
                                None,
                            ):
                                cleanup_failed = True
                                break
                            if accounting.active_processes == 0:
                                break
                            if monotonic() >= deadline:
                                cleanup_failed = True
                                break
                            sleep(0.01)
            finally:
                _winapi.CloseHandle(job)
            if process is not None:
                if (
                    not assigned
                    and _winapi.WaitForSingleObject(process, 0) != _winapi.WAIT_OBJECT_0
                ):
                    try:
                        _winapi.TerminateProcess(process, 1)
                    except OSError:
                        if (
                            _winapi.WaitForSingleObject(process, 5000)
                            != _winapi.WAIT_OBJECT_0
                        ):
                            raise WorkerLimitError("WORKER_CLEANUP_FAILED") from None
                if _winapi.WaitForSingleObject(process, 5000) != _winapi.WAIT_OBJECT_0:
                    raise WorkerLimitError("WORKER_CLEANUP_FAILED")
            if cleanup_failed:
                raise WorkerLimitError("WORKER_CLEANUP_FAILED")
        finally:
            if process is not None:
                _winapi.CloseHandle(process)
            if thread is not None:
                _winapi.CloseHandle(thread)
