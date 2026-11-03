from pathlib import Path
import os
import platform
import subprocess
import sys
from time import monotonic, sleep

import pytest

from pipewhy.execution import _linux_launcher
from pipewhy.execution._windows_job import run_windows_worker


def test_interrupt_stops_active_windows_worker(tmp_path, monkeypatch):
    if sys.platform != "win32":
        pytest.skip("Windows Job Object acceptance")
    import _winapi
    import ctypes
    from ctypes import wintypes

    marker = tmp_path / "worker.pid"
    code = "import os,pathlib,sys,time;pathlib.Path(sys.argv[1]).write_text(str(os.getpid()));time.sleep(30)"
    wait = _winapi.WaitForSingleObject
    interrupted = False

    def interrupt(handle, milliseconds):
        nonlocal interrupted
        if milliseconds == 10000 and not interrupted:
            deadline = monotonic() + 5
            ready = False
            while not ready and monotonic() < deadline:
                try:
                    ready = marker.read_text().isdigit()
                except OSError:
                    ready = False
                if not ready:
                    sleep(0.01)
            assert ready
            interrupted = True
            raise KeyboardInterrupt
        return wait(handle, milliseconds)

    monkeypatch.setattr(_winapi, "WaitForSingleObject", interrupt)
    environment = {
        key: os.environ[key]
        for key in ("SystemRoot", "TEMP", "TMP")
        if key in os.environ
    }
    with pytest.raises(KeyboardInterrupt):
        run_windows_worker(
            [sys.executable, "-I", "-c", code, str(marker)],
            memory_bytes=256 * 1024 * 1024,
            timeout_ms=10000,
            environment=environment,
        )
    assert interrupted
    pid = int(marker.read_text())
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    handle = kernel.OpenProcess(0x00100000, False, pid)
    if handle:
        try:
            assert wait(handle, 5000) == _winapi.WAIT_OBJECT_0
        finally:
            _winapi.CloseHandle(handle)
    else:
        assert ctypes.get_last_error() == 87


def test_interrupt_stops_active_linux_worker(tmp_path, monkeypatch):
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Linux x86_64 worker acceptance")
    bootstrap = """import sys,time,os
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import prepare_linux_worker
prepare_linux_worker(memory_bytes=int(sys.argv[2]),parent_pid=int(sys.argv[3]),parent_tid=int(sys.argv[4]))
Path(sys.argv[5], 'worker.pid').write_text(str(os.getpid()))
time.sleep(30)
"""
    monkeypatch.setattr(_linux_launcher, "_BOOTSTRAP", bootstrap)
    real_popen = subprocess.Popen
    children = []

    class InterruptedProcess:
        def __init__(self, *args, **kwargs):
            self.process = real_popen(*args, **kwargs)
            self.interrupted = False
            children.append(self.process)

        def poll(self):
            return self.process.poll()

        def kill(self):
            return self.process.kill()

        def wait(self, timeout):
            if not self.interrupted:
                deadline = monotonic() + 5
                marker = tmp_path / "worker.pid"
                while (
                    not marker.exists()
                    and self.process.poll() is None
                    and monotonic() < deadline
                ):
                    sleep(0.01)
                assert marker.exists()
                self.interrupted = True
                raise KeyboardInterrupt
            return self.process.wait(timeout=timeout)

    monkeypatch.setattr(_linux_launcher.subprocess, "Popen", InterruptedProcess)
    with pytest.raises(KeyboardInterrupt):
        _linux_launcher.run_linux_worker(
            executable=sys.executable,
            package_root=(Path(__file__).parents[2] / "src").resolve(),
            directory=tmp_path,
            memory_bytes=1073741824,
            timeout_ms=10000,
            environment={},
        )
    assert len(children) == 1 and children[0].poll() is not None
