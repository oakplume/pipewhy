from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import time

import pytest

from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata


@pytest.mark.parametrize("phase", ["pre_publish", "post_publish"])
def test_killed_writer_never_exposes_a_partially_written_snapshot(tmp_path, phase):
    root = tmp_path / "repository"
    context = FingerprintContext(sha256(b"field 0 uint64").hexdigest())
    state = fingerprint([encode_record([(0, 42)]), encode_record([(0, 7)])], context)
    metadata = SnapshotMetadata(
        "a" * 32,
        "fixture",
        "baseline-v1",
        "captured-immutable-version",
        "artifact:2",
        1,
        2,
        context,
        "dataset",
        "COMPLETE",
        2,
        2,
    )
    helper = Path(__file__).parents[1] / "helpers" / "snapshot_interrupt.py"
    command = [
        sys.executable,
        str(helper),
        str(root),
        phase,
        json.dumps(metadata.to_dict()),
        json.dumps([str(word) for word in state.words]),
    ]
    with subprocess.Popen(
        command,
        cwd=tmp_path,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        ready = root / "ready"
        deadline = time.monotonic() + 10
        try:
            while (
                not ready.exists()
                and process.poll() is None
                and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            reached_phase = ready.exists()
        finally:
            if process.poll() is None:
                process.kill()
            _, errors = process.communicate(timeout=10)
    assert reached_phase, errors
    assert process.returncode != 0
    store = LocalSnapshotStore(root)
    if phase == "pre_publish":
        assert store.list_snapshots() == ()
        attempts = store.inspect_incomplete()
        assert len(attempts) == 1
        assert attempts[0].phase == "VALIDATED"
        with pytest.raises(FileNotFoundError):
            store.open(metadata.snapshot_id)
    else:
        assert store.list_snapshots() == (metadata.snapshot_id,)
        assert store.inspect_incomplete() == ()
        reopened = store.open(metadata.snapshot_id)
        assert (
            FingerprintState.from_words(context, reopened.arrays["fingerprint"])
            == state
        )
