"""Bounded CLI-1 explanation composition over existing C7 selected pages."""

import json
from typing import Literal, NamedTuple

from pipewhy.compare import Availability
from pipewhy.export.json import _document
from pipewhy.export.text import _details, _TextOutput, text_result
from pipewhy.lineage.timing import RankingStatus
from pipewhy.lineage.checks import EdgeCheck
from pipewhy.query import DiffPage, IncidentPage, ImpactPage, QueryReason
from pipewhy.query.selectors import Selection


class ConditionCounts(NamedTuple):
    passed: int
    failed: int
    unknown: int
    incomparable: int


class RegistryState(NamedTuple):
    registry_id: str
    persistence: Literal["transient", "derived-unsaved", "saved"]
    base_snapshot_id: str | None
    saved_snapshot_id: str | None
    observation_count: int
    episode_count: int
    input_identity: str


class WhyResult(NamedTuple):
    availability: Availability
    reason: QueryReason
    selected_artifact_id: int | None
    selection: Selection | None
    comparison: DiffPage
    incidents: IncidentPage | None
    impact: ImpactPage | None
    scope_ranking_status: RankingStatus
    scope_candidate_count: int
    scope_earliest_candidate_count: int
    condition_scope: str
    conditions: ConditionCounts | None
    registry: RegistryState
    analysis_scope: str = "current-capture-pair"
    checks: tuple[EdgeCheck, ...] = ()
    check_limit: int = 1000
    checks_truncated: bool = False


def json_why_result(result: WhyResult) -> str:
    if type(result) is not WhyResult:
        raise TypeError("Why output requires a selected WhyResult composition")
    return _document("why", result)


def text_why_result(
    result: WhyResult,
    *,
    width: int = 100,
    ascii_only: bool = False,
    max_bytes: int = 8388608,
) -> str:
    """Apply one complete-output byte budget across metadata and all selected pages."""
    if type(result) is not WhyResult:
        raise TypeError("Why output requires a selected WhyResult composition")
    output = _TextOutput(width, ascii_only, max_bytes)
    output.line(f"PIPEWHY WHY | {result.availability} | {result.reason}")
    output.line(
        f"Scope candidates {result.scope_candidate_count}; earliest {result.scope_ranking_status.name}; possibly earliest {result.scope_earliest_candidate_count}"
    )
    metadata = json.loads(json_why_result(result))["result"]
    for name in ("comparison", "incidents", "impact"):
        metadata.pop(name)
    _details(output, metadata, "")
    for title, page in (
        ("Selected comparison", result.comparison),
        ("Selected incident evidence", result.incidents),
        ("Selected potential and observed impact", result.impact),
    ):
        output.line(title)
        if page is None:
            output.line("Selection unavailable")
        else:
            rendered = text_result(
                page, width=width, ascii_only=ascii_only, max_bytes=max_bytes
            )
            for line in rendered.splitlines():
                output.line(line)
    return output.stream.getvalue()
