"""OS-owned local coordinator lock, released automatically on process death."""

from collections.abc import Generator
from contextlib import contextmanager
import errno
import os
from pathlib import Path
import stat

from pipewhy.execution.journal import RunJournal


class RunBusyError(RuntimeError):
    """Another coordinator currently owns this run's OS file lock."""


def _lock(descriptor: int, acquire: bool) -> None:
    if os.name == "nt":
        import msvcrt

        os.lseek(descriptor, 0, os.SEEK_SET)
        msvcrt.locking(descriptor, msvcrt.LK_NBLCK if acquire else msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(
            descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB if acquire else fcntl.LOCK_UN
        )


@contextmanager
def coordinator_lock(directory: str | Path) -> Generator[None]:
    journal = RunJournal.open(directory)
    target = journal.directory / "coordinator.lock"
    if target.is_symlink():
        raise ValueError("Coordinator lock must not be a symlink")
    if target.exists() and not stat.S_ISREG(target.lstat().st_mode):
        raise ValueError("Coordinator lock must be a regular file")
    with target.open("a+b") as lockfile:
        status = os.fstat(lockfile.fileno())
        if not stat.S_ISREG(status.st_mode):
            raise ValueError("Coordinator lock must be a regular file")
        if status.st_size == 0:
            lockfile.write(b"\0")
            lockfile.flush()
            os.fsync(lockfile.fileno())
        try:
            _lock(lockfile.fileno(), True)
        except OSError as error:
            if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
            raise RunBusyError(
                "Execution run already has an active coordinator"
            ) from error
        try:
            RunJournal.open(directory)
            yield
        finally:
            _lock(lockfile.fileno(), False)
