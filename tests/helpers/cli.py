import os
from pathlib import Path
import subprocess
import sys


def invoke(directory, *arguments):
    executable = Path(sys.executable).with_name(
        "pipewhy.exe" if os.name == "nt" else "pipewhy"
    )
    command = [str(executable)]
    if os.name == "nt" and not executable.exists():
        # Poetry installs a Python launcher plus .cmd; avoid invoking a shell.
        command = [sys.executable, str(executable.with_suffix(""))]
    return subprocess.run(
        [*command, *arguments], cwd=directory, capture_output=True, timeout=60
    )
