"""Child-process entry point for interrupting a real CLI scan at publication."""

from pathlib import Path
import sys
from unittest.mock import patch

from pipewhy.cli import main
from pipewhy.snapshots import store as store_module


def interrupt_scan() -> int:
    configuration, directory, identifier = sys.argv[1:]
    original_rename = store_module.os.rename

    def before_publication(source, destination):
        (Path(directory) / "scan-ready").write_text("VALIDATED", encoding="utf-8")
        sys.stdin.readline()
        original_rename(source, destination)

    with patch("pipewhy.snapshots.store.os.rename", before_publication):
        return main(
            [
                "scan",
                "fixture",
                "--config",
                configuration,
                "--source-version",
                "baseline-v1",
                "--snapshot-id",
                identifier,
                "--retain",
                "value",
                "--format",
                "json",
            ]
        )


if __name__ == "__main__":
    raise SystemExit(interrupt_scan())
