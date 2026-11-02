import errno
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from hashlib import sha256

import pytest

from pipewhy.execution import (
    ExecutionPlan,
    Partition,
    RunBusyError,
    RunJournal,
    coordinator_lock,
)
from pipewhy.execution import locks
from pipewhy.fingerprint.records import FingerprintContext

PLAN = ExecutionPlan(
    "lock-source",
    "v1",
    sha256(b"source").hexdigest(),
    "0",
    1,
    FingerprintContext(sha256(b"lock schema").hexdigest()),
    0,
    (Partition("empty:0", 0, 0),),
)


def test_real_lock_excludes_second_owner_and_releases_after_exception(tmp_path):
    run = RunJournal.create(tmp_path, PLAN)
    with coordinator_lock(run.directory):
        with pytest.raises(RunBusyError):
            with coordinator_lock(run.directory):
                pytest.fail("A second coordinator must not acquire the run")
    with pytest.raises(RuntimeError, match="body failure"):
        with coordinator_lock(run.directory):
            raise RuntimeError("body failure")
    with coordinator_lock(run.directory):
        assert (run.directory / "coordinator.lock").is_file()


def test_unexpected_lock_io_failure_is_not_mislabeled_busy(tmp_path, monkeypatch):
    run = RunJournal.create(tmp_path, PLAN)

    def fail(*args):
        raise OSError(errno.EIO, "lock device failed")

    monkeypatch.setattr(locks, "_lock", fail)
    with pytest.raises(OSError, match="device failed"):
        with coordinator_lock(run.directory):
            pytest.fail("A failed lock must not enter the critical section")


def test_unsafe_lock_node_is_rejected(tmp_path, monkeypatch):
    run = RunJournal.create(tmp_path, PLAN)
    target = run.directory / "coordinator.lock"
    target.mkdir()
    with pytest.raises(ValueError, match="regular file"):
        with coordinator_lock(run.directory):
            pytest.fail("Directory lock nodes are invalid")
    monkeypatch.setattr(Path, "is_symlink", lambda path: path == target)
    with pytest.raises(ValueError, match="symlink"):
        with coordinator_lock(run.directory):
            pytest.fail("Symlink lock nodes are invalid")


def test_posix_lock_flags_are_exact(monkeypatch):
    calls = []
    fake = SimpleNamespace(
        LOCK_EX=1, LOCK_NB=2, LOCK_UN=8, flock=lambda *args: calls.append(args)
    )
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "fcntl", fake)
        patch.setattr(locks.os, "name", "posix")
        locks._lock(99, True)
        locks._lock(99, False)
    assert calls == [(99, 3), (99, 8)]


def test_windows_lock_flags_and_offset_are_exact(tmp_path, monkeypatch):
    calls = []
    fake = SimpleNamespace(
        LK_NBLCK=2, LK_UNLCK=0, locking=lambda *args: calls.append(args)
    )
    with (tmp_path / "byte-lock").open("w+b") as source:
        source.write(b"lock")
        descriptor = source.fileno()
        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "msvcrt", fake)
            patch.setattr(locks.os, "name", "nt")
            locks._lock(descriptor, True)
            locks._lock(descriptor, False)
        assert os.lseek(descriptor, 0, os.SEEK_CUR) == 0
    assert calls == [(descriptor, 2, 1), (descriptor, 0, 1)]
