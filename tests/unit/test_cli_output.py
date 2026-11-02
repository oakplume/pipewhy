from io import BytesIO, StringIO
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipewhy.cli.output import emit_output, output_path


def test_stdout_uses_exact_utf8_bytes_or_text_only_capture(monkeypatch):
    binary = BytesIO()
    with monkeypatch.context() as patch:
        patch.setattr("sys.stdout", SimpleNamespace(buffer=binary))
        emit_output("量\n", None)
    assert binary.getvalue() == "量\n".encode("utf-8")
    text = StringIO()
    with monkeypatch.context() as patch:
        patch.setattr("sys.stdout", text)
        emit_output("量\n", None)
    assert text.getvalue() == "量\n"


def test_file_creation_is_exclusive_and_bytes_are_utf8(tmp_path):
    destination = tmp_path / "output.txt"
    assert output_path(destination, overwrite=False, protected=()) == destination
    assert output_path(None, overwrite=False, protected=(tmp_path,)) is None
    emit_output("量\n", destination)
    assert destination.read_bytes() == "量\n".encode("utf-8")
    with pytest.raises(FileExistsError):
        emit_output("replacement", destination)
    assert destination.read_bytes() == "量\n".encode("utf-8")


def test_overwrite_replaces_entry_without_corrupting_an_input_hardlink(tmp_path):
    original = tmp_path / "input"
    original.write_bytes(b"keep")
    destination = tmp_path / "output"
    os.link(original, destination)
    emit_output("量\n", destination, overwrite=True)
    assert destination.read_bytes() == "量\n".encode("utf-8")
    assert original.read_bytes() == b"keep"
    assert not list(tmp_path.glob(".pipewhy-*"))


def test_failed_replacement_reports_error_keeps_original_and_cleans_temporary(
    tmp_path, monkeypatch
):
    destination = tmp_path / "output"
    destination.write_bytes(b"original")

    def denied(*args):
        raise PermissionError("replacement denied")

    monkeypatch.setattr("pipewhy.cli.output.os.replace", denied)
    with pytest.raises(PermissionError, match="replacement denied"):
        emit_output("replacement", destination, overwrite=True)
    assert destination.read_bytes() == b"original"
    assert not list(tmp_path.glob(".pipewhy-*"))


def test_invalid_destination_paths_fail_before_writing(tmp_path):
    with pytest.raises(IsADirectoryError, match="directory"):
        output_path(tmp_path, overwrite=True, protected=())
    with pytest.raises(FileNotFoundError, match="parent"):
        output_path(tmp_path / "missing" / "result", overwrite=False, protected=())
    source = tmp_path / "source"
    source.mkdir()
    with pytest.raises(ValueError, match="cannot replace"):
        output_path(source / "result", overwrite=True, protected=(source,))


def test_resolved_directory_alias_cannot_write_into_protected_input(
    tmp_path, monkeypatch
):
    protected = tmp_path / "source"
    protected.mkdir()
    destination = tmp_path / "alias" / "result"
    original = Path.resolve

    def resolve(path, *args, **kwargs):
        return (
            protected / "result"
            if path == destination
            else original(path, *args, **kwargs)
        )

    monkeypatch.setattr(Path, "resolve", resolve)
    with pytest.raises(ValueError, match="cannot replace"):
        output_path(destination, overwrite=True, protected=(protected,))
