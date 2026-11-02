from hashlib import sha256
import json
from pathlib import Path
import shutil

import pytest

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.snapshots import LocalSnapshotStore

pytestmark = pytest.mark.cuda
FIXTURES = Path(__file__).parents[1] / "fixtures"
ORACLE = json.loads((FIXTURES / "thin_slice_oracle.json").read_bytes())


def snapshot_checksums(store, identifier):
    directory = store.snapshots / identifier
    return {
        path.relative_to(directory).as_posix(): sha256(path.read_bytes()).hexdigest()
        for path in directory.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize("version", ["baseline-v1", "mutation-v1", "missing-v1"])
@pytest.mark.parametrize("batch_size", [1, 7])
def test_real_gpu_and_cpu_saved_lanes_match_literal_slice_after_source_goes_offline(
    tmp_path, version, batch_size
):
    source_path = tmp_path / "source"
    shutil.copytree(FIXTURES / "local", source_path)
    source = SourceConfiguration("local-fixture", source_path)
    saved = {}
    for backend in ("cpu", "cuda"):
        store = LocalSnapshotStore(tmp_path / backend)
        captured = scan_fixture(
            source,
            store,
            version,
            backend=backend,
            batch_size=batch_size,
            retain="value",
        )
        saved[backend] = (
            store,
            captured.metadata.snapshot_id,
            snapshot_checksums(store, captured.metadata.snapshot_id),
        )
    offline = tmp_path / "offline-source"
    assert (
        source_path.resolve().parent == offline.parent.resolve() == tmp_path.resolve()
    )
    source_path.rename(offline)
    assert not source_path.exists()
    expected = ORACLE["captures"][version]
    reopened = {}
    for backend, (store, identifier, checksums) in saved.items():
        captured = store.open(identifier)
        reopened[backend] = captured
        assert snapshot_checksums(store, identifier) == checksums
        bundle = load_capture(captured)
        assert bundle.backend == backend
        metadata = captured.metadata.to_dict()
        assert metadata["coverage"]["status"] == expected["coverage"]
        assert metadata["coverage"]["expected_records"] == expected["expected_records"]
        assert metadata["coverage"]["returned_records"] == expected["returned_records"]
        for name, value in ORACLE["context"].items():
            assert metadata["fingerprint"][name] == value
        for artifact, group in expected["groups"].items():
            row = int(artifact)
            start = captured.arrays["c6_fingerprint_offset"][row]
            length = captured.arrays["c6_fingerprint_length"][row]
            words = list(
                map(
                    str, captured.arrays["c6_fingerprint_words"][start : start + length]
                )
            )
            assert words == (
                [] if group is None else ORACLE["groups"][group]["fingerprint_words"]
            )
            if group is None:
                assert captured.arrays["c6_observation_status"][row] == 2
                assert captured.arrays["c6_read_complete"][row] == 0
        assert snapshot_checksums(store, identifier) == checksums
    assert reopened["cpu"].metadata.context == reopened["cuda"].metadata.context
    for name in (
        "c6_fingerprint_words",
        "c6_fingerprint_offset",
        "c6_fingerprint_length",
        "c6_observation_status",
        "c6_read_complete",
        "record_words",
        "record_offsets",
        "record_lengths",
        "record_artifact_id",
    ):
        assert (
            reopened["cpu"].arrays[name].tolist()
            == reopened["cuda"].arrays[name].tolist()
        )
