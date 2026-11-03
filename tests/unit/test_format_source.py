from hashlib import sha256
import os

import pytest

from pipewhy.formats import LocalSourceError, verified_local_file
from pipewhy.formats import source as boundary


def version(data: bytes) -> str:
    return sha256(data).hexdigest()


@pytest.mark.parametrize("payload", [b"", b"one record\n", b"x" * 1025])
def test_reads_exact_version_and_closes_handle(tmp_path, payload):
    path = tmp_path / "data"
    path.write_bytes(payload)
    with verified_local_file(
        path, sha256_hex=version(payload), byte_limit=2048
    ) as data:
        assert data.read() == payload
    assert data.closed


@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
def test_rejects_invalid_limit(tmp_path, limit):
    with pytest.raises(ValueError, match="positive integer"):
        with verified_local_file(
            tmp_path / "data", sha256_hex=version(b""), byte_limit=limit
        ):
            pass


@pytest.mark.parametrize("digest", ["", "A" * 64, "g" * 64, None])
def test_rejects_invalid_version_before_opening(tmp_path, digest):
    with pytest.raises(ValueError, match="SHA-256"):
        with verified_local_file(tmp_path / "missing", sha256_hex=digest, byte_limit=1):
            pass


@pytest.mark.parametrize("invalid_path", ["not-a-path"])
def test_rejects_non_path_and_missing_file(tmp_path, invalid_path):
    with pytest.raises(TypeError, match="pathlib.Path"):
        with verified_local_file(invalid_path, sha256_hex=version(b""), byte_limit=1):
            pass
    with pytest.raises(FileNotFoundError):
        with verified_local_file(
            tmp_path / "missing", sha256_hex=version(b""), byte_limit=1
        ):
            pass


def test_rejects_non_regular_source(tmp_path):
    with pytest.raises(ValueError, match="regular file"):
        with verified_local_file(tmp_path, sha256_hex=version(b""), byte_limit=1):
            pass


def test_rejects_wrong_digest_and_excess_size(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(ValueError, match="byte limit"):
        with verified_local_file(path, sha256_hex=version(b"abc"), byte_limit=2):
            pass
    with pytest.raises(LocalSourceError, match="does not match") as failure:
        with verified_local_file(path, sha256_hex=version(b"xyz"), byte_limit=3):
            pass
    assert failure.value.reason == "SOURCE_VERSION_MISMATCH"


def test_detects_content_change_and_closes_after_failure(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(ValueError, match="match|changed"):
        with verified_local_file(
            path, sha256_hex=version(b"abc"), byte_limit=3
        ) as data:
            path.write_bytes(b"xyz")
    assert data.closed


def test_detects_replaced_path(tmp_path):
    path = tmp_path / "data"
    replacement = tmp_path / "replacement"
    path.write_bytes(b"abc")
    replacement.write_bytes(b"abc")
    identity = boundary._identity(path.lstat())
    os.replace(replacement, path)
    with pytest.raises(ValueError, match="path changed"):
        boundary._check_path(path, identity)


def test_caller_error_is_not_suppressed_and_handle_closes(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(RuntimeError, match="parser failed"):
        with verified_local_file(
            path, sha256_hex=version(b"abc"), byte_limit=3
        ) as data:
            raise RuntimeError("parser failed")
    assert data.closed


def test_growth_is_not_read_beyond_limit(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(LocalSourceError, match="byte limit") as failure:
        with verified_local_file(
            path, sha256_hex=version(b"abc"), byte_limit=3
        ) as data:
            with path.open("ab") as writer:
                writer.write(b"d")
            data.read()
    assert failure.value.reason == "SOURCE_LIMIT"


def test_seek_beyond_limit_and_early_close_fail(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(ValueError, match="seek exceeds"):
        with verified_local_file(
            path, sha256_hex=version(b"abc"), byte_limit=3
        ) as data:
            data.seek(4)
    with pytest.raises(ValueError, match="closed before verification"):
        with verified_local_file(
            path, sha256_hex=version(b"abc"), byte_limit=3
        ) as data:
            data.close()


def test_bounded_reader_supports_rewind_and_lines(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"first\nsecond\n")
    with verified_local_file(
        path, sha256_hex=version(path.read_bytes()), byte_limit=13
    ) as data:
        assert data.readline() == b"first\n"
        assert data.seek(0) == 0
        assert data.read() == b"first\nsecond\n"


def test_metadata_change_with_unchanged_bytes_is_rejected(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with pytest.raises(LocalSourceError, match="changed during reading") as failure:
        with verified_local_file(path, sha256_hex=version(b"abc"), byte_limit=3):
            previous = path.stat().st_mtime_ns
            os.utime(path, ns=(previous, previous + 2_000_000_000))
    assert failure.value.reason == "SOURCE_CHANGED"


def test_invalid_seek_cannot_be_followed_by_out_of_bounds_read(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    with path.open("rb") as source:
        bounded = boundary._BoundedLocal(source, 3)
        with pytest.raises(ValueError, match="seek exceeds"):
            bounded.seek(4)
        with pytest.raises(ValueError, match="position exceeds"):
            bounded.readinto(bytearray(1))


def test_handle_changed_while_verifying(tmp_path, monkeypatch):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    original = boundary.os.fstat
    calls = 0

    def changed(fd):
        nonlocal calls
        calls += 1
        value = original(fd)
        if calls == 2:
            return os.stat_result((value.st_mode, value.st_ino + 1, *value[2:]))
        return value

    monkeypatch.setattr(boundary.os, "fstat", changed)
    with pytest.raises(ValueError, match="changed during verification"):
        with verified_local_file(path, sha256_hex=version(b"abc"), byte_limit=3):
            pass
