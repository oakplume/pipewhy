"""Export dispatch over selected pages, with derived-incident input qualifiers."""

from bisect import bisect_left
from itertools import chain
import json
from typing import NamedTuple

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.read import (
    _comparison_exit,
    _emit_page,
    _emit_payloads,
    _read_inputs,
    _render,
    run_read,
)
from pipewhy.cli.registry import save_registry
from pipewhy.cli.why import _incident_inputs, _registry_state
from pipewhy.compare import Availability
from pipewhy.export import RegistryState
from pipewhy.export.json import _dump, _encode
from pipewhy.export.text import _details, _TextOutput
from pipewhy.lineage import LineageContext, divergence_candidates, impact
from pipewhy.query import (
    IncidentFilter,
    IntegrityPage,
    incident_query,
    integrity_query,
    impact_query,
    snapshot_query,
)
from pipewhy.query.diffs import _selection
from pipewhy.query.selectors import Selection, SelectionStatus
from pipewhy.snapshots import SnapshotMetadata


class _IncidentExportContext(NamedTuple):
    input_summary: IntegrityPage
    registry: RegistryState
    selection: Selection | None
    before_metadata: SnapshotMetadata
    after_metadata: SnapshotMetadata
    lineage_context: LineageContext
    analysis_scope: str = "current-capture-pair"
    schema_version: str = "cli-export-context-v2"


def _qualified_render(page, context: _IncidentExportContext, options):
    text, metadata = _render(page, options)
    if options.format in ("json", "csv"):
        document = json.loads(text if options.format == "json" else metadata)
        document["coordination"] = _encode(context)
        if options.format == "json":
            return _dump(document), None
        return text, _dump(document)
    output = _TextOutput(options.width, options.ascii_only, options.max_output_bytes)
    for line in text.splitlines():
        output.line(line)
    _details(output, _encode(context), "coordination")
    return output.stream.getvalue(), None


def _incident_export(options, store, destination, companion):
    inputs = _incident_inputs(options, store)
    selected = None
    selection = None
    if options.selector is not None:
        selected = options.selector.artifact_id
        if selected is None:
            selection = inputs.after.catalog.resolve(options.selector)
            if selection.status is not SelectionStatus.FOUND:
                raise ValueError(
                    "Incident export requires a uniquely resolved captured name/path"
                )
            selected = selection.artifact_id
    page = incident_query(
        inputs.registry,
        IncidentFilter(
            source_namespace=inputs.after.snapshot.metadata.source_namespace,
            scope=inputs.after.snapshot.metadata.scope,
            artifact_id=selected,
        ),
        sources=(inputs.incoming,),
        limit=options.limit,
        cursor=options.cursor,
        event_limit=options.event_limit,
        support_limit=options.support_limit,
        max_key_bytes=options.max_key_bytes,
    )
    state = _registry_state(options, inputs, page.availability)
    context = _IncidentExportContext(
        integrity_query(inputs.ranking.divergence.comparison, registry=inputs.registry),
        state,
        selection,
        inputs.before_metadata,
        inputs.after.snapshot.metadata,
        inputs.after.index.graph.context,
    )
    rows, _, availability, _ = _selection(
        inputs.ranking.divergence.comparison, options.selector, inputs.after.catalog
    )
    exit_code = _comparison_exit(inputs.ranking.divergence.comparison, rows)
    if (
        page.availability is Availability.UNAVAILABLE
        or availability is Availability.UNAVAILABLE
        or context.lineage_context.coverage != "COMPLETE_WITHIN_SCOPE"
    ):
        exit_code = 4
    elif page.total_count:
        exit_code = max(exit_code, 1)
    text, metadata = _qualified_render(page, context, options)
    if state.saved_snapshot_id is not None:
        save_registry(
            inputs.registry,
            store,
            inputs.after.snapshot.metadata,
            state.saved_snapshot_id,
            parent_id=options.registry_snapshot,
        )
    _emit_payloads(text, metadata, options, destination, companion)
    return exit_code


def run_export(options) -> int:
    if options.operation in ("diff", "lineage", "integrity"):
        return run_read(options)
    store, destination, companion = _read_inputs(options)
    if options.operation == "incident":
        return _incident_export(options, store, destination, companion)
    common = {
        "limit": options.limit,
        "cursor": options.cursor,
        "max_label_bytes": options.max_label_bytes,
    }
    if options.operation == "snapshot":
        captured = load_capture(store.open(options.snapshot))
        page = snapshot_query(captured.catalog, options.selector, **common)
        exit_code = (
            4
            if page.availability is Availability.UNAVAILABLE
            or not page.discovery_complete
            else 0
        )
    else:
        before = load_capture(store.open(options.before))
        after = (
            before
            if options.before == options.after
            else load_capture(store.open(options.after))
        )
        selection = after.catalog.resolve(options.selector)
        if selection.status is not SelectionStatus.FOUND:
            raise ValueError("Impact export requires a known uniquely captured root")
        divergence = divergence_candidates(
            after.index, before.observations, after.observations
        )
        full = impact(after.index, (selection.artifact_id,), divergence=divergence)
        page = impact_query(full, catalog=after.catalog, **common)
        identifiers = divergence.comparison.columns["artifact_id"]
        rows = []
        for identifier in chain(full.start_ids, full.columns["artifact_id"]):
            row = bisect_left(identifiers, identifier)
            if row < len(identifiers) and identifiers[row] == identifier:
                rows.append(row)
        exit_code = _comparison_exit(divergence.comparison, rows)
        if (
            page.availability is Availability.UNAVAILABLE
            or full.graph.coverage != "COMPLETE_WITHIN_SCOPE"
            or page.scope_without_observation_count
        ):
            exit_code = 4
    _emit_page(page, options, destination, companion)
    return exit_code
