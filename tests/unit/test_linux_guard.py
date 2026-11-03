from pathlib import Path
import platform
import subprocess
import sys
from typing import cast

import pytest

from pipewhy.execution._linux_guard import LinuxWorkerError, prepare_linux_worker


def test_nonlinux_platform_is_rejected(monkeypatch):
    monkeypatch.setattr(sys, "platform", "unsupported")
    with pytest.raises(LinuxWorkerError, match="WORKER_PLATFORM_UNSUPPORTED"):
        prepare_linux_worker(memory_bytes=1, parent_pid=2, parent_tid=2)


LINUX_X64 = sys.platform == "linux" and platform.machine() == "x86_64"


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
@pytest.mark.parametrize(
    "memory,parent",
    [(True, 2), (0, 2), (-1, 2), (2**63, 2), (1, True), (1, 0), (1, -1)],
)
def test_invalid_worker_configuration_is_rejected(memory, parent):
    with pytest.raises(ValueError):
        prepare_linux_worker(
            memory_bytes=cast(int, memory), parent_pid=cast(int, parent), parent_tid=2
        )


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
@pytest.mark.parametrize("thread_id", [0, -1, True])
def test_invalid_parent_thread_id_is_rejected(thread_id):
    with pytest.raises(ValueError):
        prepare_linux_worker(
            memory_bytes=1, parent_pid=2, parent_tid=cast(int, thread_id)
        )


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_existing_thread_fails_closed_before_limits_are_applied():
    source_root = Path(__file__).parents[2] / "src"
    program = r"""import os,sys,threading
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import LinuxWorkerError,prepare_linux_worker
event=threading.Event();started=threading.Event()
def wait():
 started.set();event.wait(timeout=5)
thread=threading.Thread(target=wait);thread.start();assert started.wait(timeout=5)
try:
 try:
  prepare_linux_worker(memory_bytes=1073741824,parent_pid=os.getppid(),parent_tid=os.getppid())
 except LinuxWorkerError as error:
  assert error.reason=='WORKER_THREAD_STATE_UNSAFE'
 else:
  raise AssertionError('preexisting thread was accepted')
finally:
 event.set();thread.join(timeout=5)
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-c", program, str(source_root)],
        capture_output=True,
        timeout=15,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_memory_limit_parent_identity_and_process_filter_in_child():
    source_root = Path(__file__).parents[2] / "src"
    program = r"""import errno,os,resource,subprocess,sys,threading
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import prepare_linux_worker
prepare_linux_worker(memory_bytes=1073741824,parent_pid=os.getppid(),parent_tid=os.getppid())
assert resource.getrlimit(resource.RLIMIT_AS)==(1073741824,1073741824)
try:
 bytearray(2147483648)
except MemoryError:
 limited=True
else:
 raise AssertionError('memory allocation exceeded the limit')
assert limited
flag=[]
thread=threading.Thread(target=lambda:flag.append(True));thread.start();thread.join(timeout=5)
assert flag==[True] and not thread.is_alive()
try:
 child=os.fork()
except OSError as error:
 assert error.errno==errno.EPERM
else:
 if child==0: os._exit(0)
 os.waitpid(child,0)
 raise AssertionError('fork was permitted')
try:
 subprocess.run([sys.executable,'-c','pass'],timeout=5,check=True)
except OSError as error:
 assert error.errno in (errno.EPERM,errno.ENOSYS)
else:
 raise AssertionError('subprocess was permitted')
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-c", program, str(source_root)],
        capture_output=True,
        timeout=15,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
@pytest.mark.parametrize("mismatch", ["process", "thread"])
def test_wrong_parent_identity_fails_before_decoder_start(mismatch):
    source_root = Path(__file__).parents[2] / "src"
    program = r"""import os,sys
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import LinuxWorkerError,prepare_linux_worker
try:
 parent=os.getppid()+(sys.argv[2]=='process')
 thread=os.getppid() if sys.argv[2]=='process' else 2147483647
 prepare_linux_worker(memory_bytes=1073741824,parent_pid=parent,parent_tid=thread)
except LinuxWorkerError as error:
 assert error.reason=='WORKER_PARENT_SETUP_FAILED'
else:
 raise AssertionError('wrong parent was accepted')
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-c", program, str(source_root), mismatch],
        capture_output=True,
        timeout=15,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_creating_thread_exit_terminates_guarded_worker():
    source_root = Path(__file__).parents[2] / "src"
    child = r"""import sys,time
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import prepare_linux_worker
prepare_linux_worker(memory_bytes=1073741824,parent_pid=int(sys.argv[2]),parent_tid=int(sys.argv[3]))
print('ready',flush=True)
time.sleep(30)
"""
    owner = r"""import os,signal,subprocess,sys,threading
holder=[]
def launch():
 p=subprocess.Popen([sys.executable,'-I','-c',sys.argv[2],sys.argv[1],str(os.getpid()),str(threading.get_native_id())],stdout=subprocess.PIPE,text=True)
 holder.append(p)
 assert p.stdout.readline().strip()=='ready'
thread=threading.Thread(target=launch)
thread.start();thread.join(timeout=10)
assert not thread.is_alive() and holder
p=holder[0]
try:
 assert p.wait(timeout=5)==-signal.SIGKILL
finally:
 if p.poll() is None:
  p.kill();p.wait(timeout=5)
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-c", owner, str(source_root), child],
        capture_output=True,
        timeout=20,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")


@pytest.mark.skipif(not LINUX_X64, reason="Linux x86_64 worker acceptance")
def test_creator_thread_exit_during_setup_is_rejected():
    source_root = Path(__file__).parents[2] / "src"
    child = r"""import pathlib,sys,time
pid,tid=int(sys.argv[2]),int(sys.argv[3])
task=pathlib.Path(f'/proc/{pid}/task/{tid}')
deadline=time.monotonic()+5
while task.exists() and time.monotonic()<deadline: time.sleep(.01)
assert not task.exists()
sys.path.insert(0,sys.argv[1])
from pipewhy.execution._linux_guard import LinuxWorkerError,prepare_linux_worker
try:
 prepare_linux_worker(memory_bytes=1073741824,parent_pid=pid,parent_tid=tid)
except LinuxWorkerError as error:
 assert error.reason=='WORKER_PARENT_SETUP_FAILED'
else:
 raise AssertionError('dead creator thread was accepted')
"""
    owner = r"""import os,subprocess,sys,threading
holder=[]
def launch():
 holder.append(subprocess.Popen([sys.executable,'-I','-c',sys.argv[2],sys.argv[1],str(os.getpid()),str(threading.get_native_id())],stdout=subprocess.PIPE,stderr=subprocess.PIPE))
thread=threading.Thread(target=launch)
thread.start();thread.join(timeout=5)
assert not thread.is_alive() and holder
p=holder[0]
stdout,stderr=p.communicate(timeout=10)
assert p.returncode==0,stderr
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-c", owner, str(source_root), child],
        capture_output=True,
        timeout=20,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", errors="replace")
