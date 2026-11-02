from array import array
from dataclasses import replace
from pathlib import Path

import pytest

from pipewhy.cli.analysis import analyze_captures
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.compare import Status, Reason
from pipewhy.lineage import CheckStatus, RankingStatus, EvidenceKind, CandidateFlags
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.mark.parametrize("profile", list(Profile))
@pytest.mark.parametrize("mode", ["multiset", "ordered"])
@pytest.mark.parametrize("retain", ["dataset", "value"])
@pytest.mark.parametrize("version", ["baseline-v1", "mutation-v1", "missing-v1"])
def test_captured_condition_checks_and_historical_candidates_keep_clock_and_retention_qualifiers(
    tmp_path, profile, mode, retain, version
):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(
        scan_fixture(
            source, store, "baseline-v1", retain=retain, profile=profile, mode=mode
        )
    )
    after = load_capture(
        scan_fixture(source, store, version, retain=retain, profile=profile, mode=mode)
    )
    ranking = analyze_captures(before, after)
    divergence = ranking.divergence
    checks = divergence.checks
    assert [check.edge_id for check in checks] == [0, 1, 2]
    if version == "mutation-v1":
        expected = [
            CheckStatus.FAIL,
            CheckStatus.FAIL if retain == "value" else CheckStatus.UNKNOWN,
            CheckStatus.FAIL,
        ]
    else:
        expected = [
            CheckStatus.PASS,
            (
                CheckStatus.PASS
                if retain == "value" and version == "baseline-v1"
                else CheckStatus.UNKNOWN
            ),
            CheckStatus.PASS,
        ]
    assert [check.status for check in checks] == expected
    assert all(
        check.data.snapshot_id == after.snapshot.metadata.snapshot_id
        for check in checks
    )
    assert all(
        check.evidence is not None
        and check.evidence.kind is EvidenceKind.DECLARED
        and not check.evidence.timing_known
        for check in checks
    )
    assert checks[1].content_status is (
        Status.UNKNOWN if version == "missing-v1" else Status.CHANGED
    )
    assert divergence.candidates["artifact_id"].tolist() == (
        [2] if version == "mutation-v1" else []
    )
    assert ranking.windows is None
    assert ranking.status is (
        RankingStatus.UNKNOWN if version == "mutation-v1" else RankingStatus.EMPTY
    )
    assert ranking.columns["time_valid"].tolist() == (
        [0] if version == "mutation-v1" else []
    )
    if version == "mutation-v1":
        flags = divergence.candidates["flags"][0]
        assert (
            flags & CandidateFlags.INCOMING_FAILED
            and flags & CandidateFlags.OUTGOING_FAILED
        )
        assert divergence.supports["check_index"].tolist() == [0, 1, 2]
    elif version == "missing-v1":
        assert divergence.comparison.after.capture_failures == (
            "3:INJECTED_READ_FAILURE",
        )
        assert divergence.comparison.columns["status"].tolist() == [4, 0, 0, 4, 0]


def test_scoped_isolated_change_does_not_invent_an_upstream_condition_or_time(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(scan_fixture(source, store, "baseline-v1", scope=2))
    after = load_capture(scan_fixture(source, store, "mutation-v1", scope=2))
    ranking = analyze_captures(before, after)
    assert not ranking.divergence.checks
    assert ranking.divergence.candidates["artifact_id"].tolist() == [2]
    assert ranking.divergence.candidates["flags"][0] & CandidateFlags.NO_INCOMING_CHECK
    assert ranking.status is RankingStatus.UNKNOWN and ranking.windows is None


def test_incompatible_capture_namespace_is_preserved_without_a_false_candidate(
    tmp_path,
):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = scan_fixture(source, store, "baseline-v1", retain="value")
    before = load_capture(
        before._replace(metadata=replace(before.metadata, source_namespace="other"))
    )
    after = load_capture(scan_fixture(source, store, "mutation-v1", retain="value"))
    ranking = analyze_captures(before, after)
    assert ranking.divergence.comparison.overall is Status.INCOMPARABLE
    assert ranking.divergence.comparison.reason is Reason.NAMESPACE_MISMATCH
    assert not len(ranking.divergence.candidates["artifact_id"])
    assert ranking.status is RankingStatus.EMPTY


def test_unsupported_captured_relation_remains_a_qualified_incomparable_check(tmp_path):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(scan_fixture(source, store, "baseline-v1"))
    after = scan_fixture(source, store, "mutation-v1")
    after = load_capture(
        after._replace(
            arrays={
                **after.arrays,
                "lineage_relation_id": memoryview(array("B", [2, 1, 0]).tobytes()),
            }
        )
    )
    ranking = analyze_captures(before, after)
    assert ranking.divergence.checks[0].status is CheckStatus.INCOMPARABLE
    assert (
        ranking.divergence.candidates["flags"][0] & CandidateFlags.INCOMING_INCOMPARABLE
    )
