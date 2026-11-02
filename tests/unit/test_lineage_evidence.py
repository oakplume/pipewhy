from dataclasses import replace

import pytest

from pipewhy.lineage import Evidence, EvidenceKind
from pipewhy.model.tables import NULL_ID

BASE = Evidence(0, EvidenceKind.DECLARED, "fixture-adapter", "declarations-v1", True)


def test_evidence_retains_unknown_timing_and_declared_provenance():
    assert BASE.kind is EvidenceKind.DECLARED
    assert BASE.started_at_ns is None and BASE.finished_at_ns is None
    assert BASE.clock_domain is None and not BASE.timing_known
    assert BASE.complete and BASE.producer == "fixture-adapter"
    with pytest.raises(AttributeError):
        setattr(BASE, "complete", False)


def test_explicit_unknown_provenance_and_incomplete_diagnostics_are_preserved():
    evidence = Evidence(7, 2, None, None, False, ("PROVENANCE_UNAVAILABLE",))
    assert evidence.kind is EvidenceKind.UNKNOWN
    assert evidence.producer is None and evidence.source_version is None
    assert evidence.diagnostics == ("PROVENANCE_UNAVAILABLE",)


def test_valid_epoch_zero_and_unsigned_maximum_are_not_null_timestamps():
    evidence = replace(
        BASE,
        kind=1,
        started_at_ns=0,
        finished_at_ns=NULL_ID,
        clock_domain="utc-clock-v1",
    )
    assert evidence.kind is EvidenceKind.OBSERVED
    assert evidence.timing_known
    assert evidence.started_at_ns == 0 and evidence.finished_at_ns == NULL_ID
    unknown_clock = replace(evidence, clock_domain=None)
    assert not unknown_clock.timing_known
    assert unknown_clock.finished_at_ns == NULL_ID


@pytest.mark.parametrize(
    "changes",
    [
        {"evidence_id": NULL_ID},
        {"evidence_id": -1},
        {"evidence_id": True},
        {"kind": True},
        {"kind": 3},
        {"kind": -1},
        {"kind": "declared"},
        {"complete": 1},
        {"producer": ""},
        {"producer": 1},
        {"source_version": ""},
        {"diagnostics": []},
        {"diagnostics": ("FAILED",)},
        {"complete": False},
        {"complete": False, "diagnostics": ("",)},
        {"complete": False, "diagnostics": (1,)},
        {"producer": None},
        {"source_version": None},
        {"kind": EvidenceKind.UNKNOWN},
        {"started_at_ns": 1},
        {"finished_at_ns": 2},
        {"started_at_ns": True, "finished_at_ns": 2},
        {"started_at_ns": -1, "finished_at_ns": 2},
        {"started_at_ns": 0, "finished_at_ns": NULL_ID + 1},
        {"started_at_ns": 2, "finished_at_ns": 1},
        {"clock_domain": "utc"},
        {"clock_domain": ""},
    ],
)
def test_invalid_evidence_cannot_claim_complete_or_ordered_provenance(changes):
    with pytest.raises(ValueError):
        replace(BASE, **changes)
