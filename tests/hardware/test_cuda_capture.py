import json
from pathlib import Path

import pytest

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.fingerprint.records import Mode
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore
from tests.helpers.cli import invoke

pytestmark = pytest.mark.cuda
FIXTURES = Path(__file__).parents[1] / "fixtures"
ORACLE = json.loads((FIXTURES / "thin_slice_oracle.json").read_bytes())


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", list(Mode))
def test_real_cuda_capture_matches_reference_arrays_across_batch_sizes(
    tmp_path, profile, mode
):
    source = SourceConfiguration("local-fixture", FIXTURES / "local")
    expected = scan_fixture(
        source,
        LocalSnapshotStore(tmp_path / "reference"),
        "baseline-v1",
        profile=profile,
        mode=mode,
        retain="value",
    )
    for size in (1, 7):
        store = LocalSnapshotStore(tmp_path / str(size))
        captured = scan_fixture(
            source,
            store,
            "baseline-v1",
            backend="cuda",
            batch_size=size,
            profile=profile,
            mode=mode,
            retain="value",
        )
        assert captured.metadata.context == expected.metadata.context
        assert (
            captured.metadata.expected_records
            == captured.metadata.returned_records
            == 8
        )
        assert load_capture(store.open(captured.metadata.snapshot_id)).backend == "cuda"
        for name in (
            "c6_fingerprint_words",
            "c6_fingerprint_offset",
            "c6_fingerprint_length",
            "record_words",
            "record_offsets",
            "record_lengths",
            "record_artifact_id",
        ):
            assert captured.arrays[name].tolist() == expected.arrays[name].tolist()


def test_real_console_cuda_and_host_auto_persist_exact_literal_fingerprints(tmp_path):
    configuration = tmp_path / "pipewhy.toml"
    configuration.write_text(
        'schema_version=1\n[store]\npath="store"\n[sources.fixture]\nkind="local-fixture"\npath='
        + json.dumps((FIXTURES / "local").as_posix())
        + "\n",
        encoding="utf-8",
    )
    store = LocalSnapshotStore(tmp_path / "store")
    for backend, identifier, resolved in (
        ("cuda", "a" * 32, "cuda"),
        ("auto", "b" * 32, "cpu"),
    ):
        result = invoke(
            tmp_path,
            "scan",
            "fixture",
            "--config",
            str(configuration),
            "--source-version",
            "baseline-v1",
            "--backend",
            backend,
            "--batch-size",
            "1",
            "--retain",
            "value",
            "--snapshot-id",
            identifier,
            "--format",
            "json",
        )
        assert result.returncode == 0 and not result.stderr, result.stderr
        captured = store.open(identifier)
        assert json.loads(result.stdout)["result"] == captured.metadata.to_dict()
        assert load_capture(captured).backend == resolved
        expected = ORACLE["captures"]["baseline-v1"]
        for artifact, group in expected["groups"].items():
            offset = captured.arrays["c6_fingerprint_offset"][int(artifact)]
            words = captured.arrays["c6_fingerprint_words"][offset : offset + 8]
            assert list(map(str, words)) == ORACLE["groups"][group]["fingerprint_words"]
