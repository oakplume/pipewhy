"""Direct child-process entry point for snapshot interruption integration tests."""

from array import array
import json
from pathlib import Path
import sys
from unittest.mock import patch

from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from pipewhy.snapshots import store as store_module


def main() -> None:
    directory, phase, metadata_json, words_json = sys.argv[1:]
    store = LocalSnapshotStore(directory)
    metadata = SnapshotMetadata.from_dict(json.loads(metadata_json))
    words = array("Q", map(int, json.loads(words_json)))

    def pause():
        (Path(directory) / "ready").write_text(phase, encoding="utf-8")
        sys.stdin.readline()

    if phase == "pre_publish":
        original_rename = store_module.os.rename

        def before_rename(source, destination):
            pause()
            original_rename(source, destination)

        with patch("pipewhy.snapshots.store.os.rename", before_rename):
            store.publish(metadata, {"fingerprint": words})
    elif phase == "post_publish":
        original_sync = store_module._sync_directory

        def after_rename(path):
            if path == store.snapshots:
                pause()
            original_sync(path)

        with patch("pipewhy.snapshots.store._sync_directory", after_rename):
            store.publish(metadata, {"fingerprint": words})
    else:
        raise ValueError("Unsupported interruption phase")


if __name__ == "__main__":
    main()
