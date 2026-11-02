from importlib.metadata import version
import subprocess
import sys

import pytest

from pipewhy.cli import main


def test_no_arguments_shows_supported_interface(capsys):
    assert main([]) == 0
    assert "--version" in capsys.readouterr().out


def test_version_comes_from_installed_metadata(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["--version"])
    assert stopped.value.code == 0
    assert capsys.readouterr().out.strip() == version("pipewhy")


def test_help_exits_successfully(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["--help"])
    assert stopped.value.code == 0
    assert "Data integrity" in capsys.readouterr().out


def test_unknown_commands_are_rejected(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["unpublished-command"])
    assert stopped.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_import_does_not_initialize_optional_dependencies():
    result = subprocess.run(
        [sys.executable, "-c", "import pipewhy, sys; print(sorted(sys.modules))"],
        capture_output=True,
        text=True,
        check=True,
    )
    for dependency in ("numba", "numpy", "cupy", "torch", "pyarrow"):
        assert f"'{dependency}'" not in result.stdout
