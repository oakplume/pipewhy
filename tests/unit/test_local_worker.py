from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import stat
import sys
from types import SimpleNamespace

import pytest

from pipewhy.formats._local_worker import (
    LocalWorkerLimits,
    launch_worker,
    staged_source,
    worker_environment,
    worker_failure,
)


def test_unknown_worker_kind_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="Unsupported worker kind"):
        launch_worker(
            tmp_path, LocalWorkerLimits(1024, 1000, 100, 200), kind="arbitrary"
        )


def test_windows_environment_includes_only_available_runtime_variables(monkeypatch):
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.delenv("TMP", raising=False)
    monkeypatch.setenv("SystemRoot", "safe")
    monkeypatch.setenv("PRIVATE_SECRET", "not-forwarded")
    result = worker_environment()
    assert result["SystemRoot"] == "safe"
    assert "TMP" not in result and "PRIVATE_SECRET" not in result


def test_failure_file_growth_after_stat_is_rejected(tmp_path, monkeypatch):
    path = tmp_path / "failure.code"
    path.write_bytes(b"x" * 65)
    original = Path.lstat

    def earlier_stat(candidate):
        if candidate == path:
            return SimpleNamespace(st_mode=stat.S_IFREG, st_size=1)
        return original(candidate)

    monkeypatch.setattr(Path, "lstat", earlier_stat)
    assert worker_failure(tmp_path, frozenset({"x"})) is None


def test_incomplete_staging_write_fails(monkeypatch, tmp_path):
    data = b"example"
    destination = tmp_path / "staged"
    original = Path.open

    @contextmanager
    def source(digest, byte_limit):
        with BytesIO(data) as stream:
            yield stream

    class ShortWrite(BytesIO):
        def write(self, value):
            super().write(value[:-1])
            return len(value) - 1

    def open_path(path, *args, **kwargs):
        return ShortWrite() if path == destination else original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_path)
    with pytest.raises(OSError, match="incomplete"):
        with staged_source(
            source, destination, sha256_hex=sha256(data).hexdigest(), byte_limit=100
        ):
            raise AssertionError("incomplete staging must not yield")
