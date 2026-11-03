"""Establish Linux worker limits before importing native decoders."""

import ctypes
import errno
import os
from pathlib import Path
import platform
import signal
import sys


class LinuxWorkerError(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class _Filter(ctypes.Structure):
    _fields_ = [
        ("code", ctypes.c_ushort),
        ("yes", ctypes.c_ubyte),
        ("no", ctypes.c_ubyte),
        ("operand", ctypes.c_uint),
    ]


class _Program(ctypes.Structure):
    _fields_ = [("length", ctypes.c_ushort), ("filters", ctypes.POINTER(_Filter))]


def prepare_linux_worker(
    *, memory_bytes: int, parent_pid: int, parent_tid: int
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        raise LinuxWorkerError("WORKER_PLATFORM_UNSUPPORTED")
    if (
        type(memory_bytes) is not int
        or not 1 <= memory_bytes <= 2**63 - 1
        or type(parent_pid) is not int
        or parent_pid < 1
        or type(parent_tid) is not int
        or parent_tid < 1
    ):
        raise ValueError("Invalid Linux worker configuration")
    try:
        if len(os.listdir("/proc/self/task")) != 1:
            raise LinuxWorkerError("WORKER_THREAD_STATE_UNSAFE")
    except OSError:
        raise LinuxWorkerError("WORKER_THREAD_STATE_UNSAFE") from None
    import resource

    try:
        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    except OSError, ValueError:
        raise LinuxWorkerError("WORKER_LIMIT_SETUP_FAILED") from None

    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl.argtypes = [
        ctypes.c_int,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
    ]
    libc.prctl.restype = ctypes.c_int
    if (
        libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0
        or os.getppid() != parent_pid
        or not Path(f"/proc/{parent_pid}/task/{parent_tid}").is_dir()
    ):
        raise LinuxWorkerError("WORKER_PARENT_SETUP_FAILED")
    if libc.prctl(38, 1, 0, 0, 0) != 0:
        raise LinuxWorkerError("WORKER_LIMIT_SETUP_FAILED")

    allow = 0x7FFF0000
    deny = 0x00050000 | errno.EPERM
    unavailable = 0x00050000 | errno.ENOSYS
    kill_process = 0x80000000
    load_word = 0x20
    jump_equal = 0x15
    jump_bits = 0x45
    return_value = 0x06
    instructions = [
        _Filter(load_word, 0, 0, 4),
        _Filter(jump_equal, 1, 0, 0xC000003E),
        _Filter(return_value, 0, 0, kill_process),
        _Filter(load_word, 0, 0, 0),
        _Filter(jump_bits, 0, 1, 0x40000000),
        _Filter(return_value, 0, 0, kill_process),
        _Filter(jump_equal, 0, 4, 56),
        _Filter(load_word, 0, 0, 16),
        _Filter(jump_bits, 1, 0, 0x00010000),
        _Filter(return_value, 0, 0, deny),
        _Filter(return_value, 0, 0, allow),
    ]
    for syscall in (57, 58):
        instructions.extend(
            (_Filter(jump_equal, 0, 1, syscall), _Filter(return_value, 0, 0, deny))
        )
    instructions.extend(
        (_Filter(jump_equal, 0, 1, 435), _Filter(return_value, 0, 0, unavailable))
    )
    instructions.append(_Filter(return_value, 0, 0, allow))
    filters = (_Filter * len(instructions))(*instructions)
    program = _Program(len(instructions), filters)
    pointer = ctypes.cast(ctypes.pointer(program), ctypes.c_void_p).value
    if pointer is None or libc.prctl(22, 2, pointer, 0, 0) != 0:
        raise LinuxWorkerError("WORKER_LIMIT_SETUP_FAILED")
    try:
        if len(os.listdir("/proc/self/task")) != 1:
            raise LinuxWorkerError("WORKER_THREAD_STATE_UNSAFE")
    except OSError:
        raise LinuxWorkerError("WORKER_THREAD_STATE_UNSAFE") from None
