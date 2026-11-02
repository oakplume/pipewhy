from decimal import Decimal
from hashlib import sha256
from itertools import count
import json
from pathlib import Path

import pytest

from pipewhy.cli.capture import scan_fixture, LOCAL_RECORD_SCHEMA_ID
from pipewhy.cli.config import SourceConfiguration
from pipewhy.compare import ArtifactObservations, ComparisonContext, compare, Status
from pipewhy.compare.observations import ROW_COLUMNS
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import FingerprintState, fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.mark.parametrize("later_wall_time", [0, 10**18])
def test_capture_interval_and_observations_survive_wall_clock_changes(
    tmp_path, monkeypatch, later_wall_time
):
    calls = []

    def wall_clock():
        calls.append(None)
        return 10000 if len(calls) == 1 else later_wall_time

    ticks = count(100, 7)
    monkeypatch.setattr("pipewhy.cli.capture.time_ns", wall_clock)
    monkeypatch.setattr("pipewhy.cli.capture.monotonic_ns", lambda: next(ticks))
    snapshot = scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        LocalSnapshotStore(tmp_path / "store"),
        "baseline-v1",
    )
    assert len(calls) == 1
    assert snapshot.metadata.started_at_ns == 10000
    assert snapshot.metadata.finished_at_ns == 10035
    assert snapshot.arrays["c6_observed_at_ns"].tolist() == [
        0,
        10007,
        10014,
        10021,
        10028,
    ]


def observations(snapshot):
    return ArtifactObservations(
        ComparisonContext.from_metadata(snapshot.metadata, discovery_complete=True),
        {
            name: snapshot.arrays["c6_" + name]
            for name in (*ROW_COLUMNS, "fingerprint_words")
        },
    )


@pytest.mark.parametrize("backend", ["reference", "cpu"])
@pytest.mark.parametrize("batch_size", [1, 100])
@pytest.mark.parametrize("mode", list(Mode))
@pytest.mark.parametrize("profile", list(Profile))
def test_scan_publishes_actual_inventory_records_and_independent_fingerprints(
    tmp_path, backend, batch_size, mode, profile
):
    store = LocalSnapshotStore(tmp_path)
    result = scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        store,
        "baseline-v1",
        snapshot_id="a" * 32,
        backend=backend,
        batch_size=batch_size,
        mode=mode,
        profile=profile,
        retain="value",
    )
    meta, saved = result
    assert meta == store.open(meta.snapshot_id).metadata
    assert meta.expected_records == meta.returned_records == 8
    assert meta.coverage == "COMPLETE" and not meta.failures
    assert meta.resolution == "value"
    assert 0 < meta.started_at_ns <= meta.finished_at_ns
    assert saved["c1_artifact_id"].tolist() == [0, 1, 2, 3, 4]
    assert saved["c1_parent_id"].tolist() == [NULL_ID, 0, 0, 0, 0]
    assert saved["c6_observation_id"].tolist() == [NULL_ID, 101, 102, 103, 104]
    assert all(
        meta.started_at_ns <= stamp <= meta.finished_at_ns
        for stamp in saved["c6_observed_at_ns"][1:]
    )
    assert saved["record_artifact_id"].tolist() == [1, 1, 2, 2, 3, 3, 4, 4]
    words, offsets, lengths = batch_views(
        saved["record_words"], saved["record_offsets"], saved["record_lengths"]
    )
    context = FingerprintContext(LOCAL_RECORD_SCHEMA_ID, profile.identity, mode)
    for position, artifact in enumerate(range(1, 5), start=1):
        amounts = [Decimal("1.00"), Decimal("2.50")] if artifact == 3 else [100, 250]
        expected = [
            encode_record(((0, key), (1, amount)), profile=profile)
            for key, amount in zip((0, 1), amounts, strict=True)
        ]
        assert [
            words[offset : offset + length].tolist()
            for offset, length in zip(
                offsets[2 * (artifact - 1) : 2 * artifact],
                lengths[2 * (artifact - 1) : 2 * artifact],
                strict=True,
            )
        ] == [record.words.tolist() for record in expected]
        start = saved["c6_fingerprint_offset"][position]
        captured = FingerprintState.from_words(
            context, saved["c6_fingerprint_words"][start : start + 8]
        )
        assert captured == fingerprint(expected, context)
    control = json.loads(bytes(saved["capture_metadata"]))
    assert (
        control["backend"] == backend and control["observation_resolution"] == "dataset"
    )
    assert (
        sha256(control["normalization_descriptor"].encode("ascii")).hexdigest()
        == meta.context.profile_id
    )
    assert saved["lineage_source_id"].tolist() == [1, 2, 2]
    declarations = json.loads(bytes(saved["declarations"]))
    assert [entry["kind"] for entry in declarations["evidence"]] == [
        "declared-copy",
        "declared-transform",
        "declared-copy",
    ]
    assert declarations["transforms"][0]["integer_factor"] == 100
    assert all(view.readonly for view in saved.values())


@pytest.mark.parametrize(
    "scope,coverage,returned,failures",
    [
        (0, "PARTIAL", 6, ("3:INJECTED_READ_FAILURE",)),
        (3, "UNAVAILABLE", 0, ("3:INJECTED_READ_FAILURE",)),
        (1, "COMPLETE", 2, ()),
    ],
)
def test_missing_read_is_not_an_empty_dataset_and_scope_preserves_outside_parent(
    tmp_path, scope, coverage, returned, failures
):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = scan_fixture(source, store, "baseline-v1", scope=scope)
    after = scan_fixture(
        source, store, "missing-v1", scope=scope, parent_id=before.metadata.snapshot_id
    )
    assert after.metadata.coverage == coverage
    assert (
        after.metadata.returned_records == returned
        and after.metadata.failures == failures
    )
    assert after.metadata.parent_id == before.metadata.snapshot_id
    assert not len(after.arrays["record_words"])
    result = compare(observations(before), observations(after))
    assert result.overall is (Status.UNKNOWN if failures else Status.SAME)
    if scope:
        assert after.arrays["c1_parent_id"].tolist() == [0]
        assert not len(after.arrays["lineage_edge_id"])
    if failures:
        rows = after.arrays["c6_artifact_id"].tolist()
        index = rows.index(3)
        assert after.arrays["c6_read_complete"][index] == 0
        assert after.arrays["c6_observation_status"][index] == 2
        assert after.arrays["c6_fingerprint_length"][index] == 0


def test_mutation_and_strict_profile_defaults_are_observable_after_reopening(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = scan_fixture(source, store, "baseline-v1")
    after = scan_fixture(source, store, "mutation-v1")
    assert before.metadata.context.profile_id == Profile.STRICT.identity
    assert before.metadata.context.mode is Mode.MULTISET
    result = compare(observations(before), observations(after))
    assert result.columns["status"].tolist() == [
        Status.CHANGED,
        Status.SAME,
        Status.CHANGED,
        Status.SAME,
        Status.SAME,
    ]
    with pytest.raises(FileExistsError, match="already published"):
        scan_fixture(
            source, store, "baseline-v1", snapshot_id=before.metadata.snapshot_id
        )
    assert store.open(before.metadata.snapshot_id).metadata == before.metadata


@pytest.mark.parametrize(
    "options,message",
    [
        ({"backend": "tpu"}, "backend"),
        ({"retain": "record"}, "retention"),
        ({"snapshot_id": "invalid"}, "Snapshot ID"),
        ({"profile": "alias"}, "Profile"),
        ({"mode": "alias"}, "Mode"),
        ({"batch_size": 0}, "Batch size"),
        ({"scope": 6}, "scope"),
    ],
)
def test_invalid_capture_controls_do_not_publish(tmp_path, options, message):
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(ValueError, match=message):
        scan_fixture(
            SourceConfiguration("local-fixture", FIXTURES),
            store,
            "baseline-v1",
            **options,
        )
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())


@pytest.mark.parametrize(
    "kind,version,message",
    [("other", "baseline-v1", "local-fixture"), ("local-fixture", "absent", "version")],
)
def test_bad_source_controls_are_rejected_before_connection(
    tmp_path, kind, version, message
):
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(ValueError, match=message):
        scan_fixture(SourceConfiguration(kind, tmp_path / "offline"), store, version)
    assert not tuple(store.snapshots.iterdir())


@pytest.mark.parametrize(
    "options", [{"scope": 2}, {"profile": Profile.LOGICAL}, {"mode": Mode.ORDERED}]
)
def test_incompatible_parent_is_rejected_before_publication(tmp_path, options):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    parent = scan_fixture(source, store, "baseline-v1")
    with pytest.raises(ValueError, match="Parent snapshot"):
        scan_fixture(
            source,
            store,
            "mutation-v1",
            parent_id=parent.metadata.snapshot_id,
            **options,
        )
    assert len(tuple(store.snapshots.iterdir())) == 1


def test_missing_parent_and_unexpected_source_exception_do_not_publish(
    tmp_path, monkeypatch
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    with pytest.raises(FileNotFoundError):
        scan_fixture(source, store, "baseline-v1", parent_id="f" * 32)

    def broken_read(*args, **kwargs):
        raise OSError("source disconnected")

    monkeypatch.setattr(LocalFixtureAdapter, "read", broken_read)
    with pytest.raises(OSError, match="source disconnected"):
        scan_fixture(source, store, "baseline-v1")
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())


def test_unknown_source_counts_are_not_mislabeled_complete(tmp_path, monkeypatch):
    from pipewhy.adapters.local import LocalFixtureAdapter

    original = LocalFixtureAdapter.read

    def unknown_counts(self, *args, **kwargs):
        return original(self, *args, **kwargs)._replace(expected_records=None)

    monkeypatch.setattr(LocalFixtureAdapter, "read", unknown_counts)
    store = LocalSnapshotStore(tmp_path)
    with pytest.raises(ValueError, match="known expected record counts"):
        scan_fixture(
            SourceConfiguration("local-fixture", FIXTURES), store, "baseline-v1"
        )
    assert not tuple(store.snapshots.iterdir()) and not tuple(store.staging.iterdir())
