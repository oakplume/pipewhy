"""Result-only UTF8 output and explicit export-file replacement."""

import os
from pathlib import Path
import sys
from tempfile import mkstemp


def output_path(
    path: Path | None, *, overwrite: bool, protected: tuple[Path, ...]
) -> Path | None:
    if path is None:
        return None
    lexical, resolved = path.absolute(), path.resolve()
    for root in protected:
        if lexical.is_relative_to(root.absolute()) or resolved.is_relative_to(
            root.resolve()
        ):
            raise ValueError(
                "Output cannot replace a configured input or snapshot-store file"
            )
    if path.is_dir():
        raise IsADirectoryError("Output must be a file, not a directory")
    if path.exists() and not overwrite:
        raise FileExistsError(
            "Output file already exists; use --overwrite to replace it"
        )
    if not path.parent.is_dir():
        raise FileNotFoundError("Output parent directory does not exist")
    return path


def emit_output(text: str, path: Path | None, *, overwrite: bool = False) -> None:
    payload = text.encode("utf-8")
    if path is None:
        binary = getattr(sys.stdout, "buffer", None)
        if binary is None:
            sys.stdout.write(text)
            sys.stdout.flush()
        else:
            binary.write(payload)
            binary.flush()
        return
    if not overwrite:
        with path.open("xb") as stream:
            stream.write(payload)
        return
    descriptor, temporary_name = mkstemp(prefix=".pipewhy-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
        # Replacing the entry preserves other hard links to the old input inode.
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)
