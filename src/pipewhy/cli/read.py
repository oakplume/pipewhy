"""Read-command coordination over verified captured bundles, without live adapters."""

from pathlib import Path

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.config import load_configuration
from pipewhy.cli.output import emit_output, output_path
from pipewhy.cli.registry import load_registry
from pipewhy.compare import Availability, compare, Reason, Status
from pipewhy.compare.classify import classify
from pipewhy.compare.context import eligibility
from pipewhy.export import (
    csv_result,
    dot_result,
    graph_text,
    hierarchy_text,
    json_result,
    text_result,
)
from pipewhy.export.json import QueryPage
from pipewhy.lineage import divergence_candidates, impact
from pipewhy.query import diff_query, integrity_query, lineage_query
from pipewhy.query.diffs import _selection
from pipewhy.query.lineage import LineagePage
from pipewhy.query.snapshots import SnapshotPage
from pipewhy.snapshots import LocalSnapshotStore


def _destinations(options, protected):
    destination = output_path(
        options.output, overwrite=options.overwrite, protected=protected
    )
    companion = None
    if options.format == "csv":
        metadata = options.metadata
        if metadata is None:
            if destination is None:
                raise ValueError("CSV stdout requires a metadata companion")
            metadata = Path(str(destination) + ".metadata.json")
        companion = output_path(
            metadata, overwrite=options.overwrite, protected=protected
        )
        if (
            destination is not None
            and companion is not None
            and destination.resolve() == companion.resolve()
        ):
            raise ValueError("CSV and metadata companion require distinct paths")
    return destination, companion


def _render(page: QueryPage, options):
    if options.format == "json":
        return json_result(page), None
    if options.format == "csv":
        return csv_result(page)
    if options.format == "dot":
        if type(page) is not LineagePage:
            raise ValueError("DOT output requires a lineage page")
        return dot_result(page), None
    if type(page) is LineagePage:
        return (
            graph_text(
                page,
                width=options.width,
                ascii_only=options.ascii_only,
                max_bytes=options.max_output_bytes,
            ),
            None,
        )
    if type(page) is SnapshotPage:
        return (
            hierarchy_text(
                page,
                width=options.width,
                ascii_only=options.ascii_only,
                max_bytes=options.max_output_bytes,
            ),
            None,
        )
    return (
        text_result(
            page,
            width=options.width,
            ascii_only=options.ascii_only,
            max_bytes=options.max_output_bytes,
        ),
        None,
    )


def _diff_exit(result, page, catalog):
    if page.availability is Availability.UNAVAILABLE:
        return 4
    rows, _, _, _ = _selection(result, page.selector, catalog)
    return _comparison_exit(result, rows)


def _comparison_exit(result, rows=None):
    if eligibility(result.before, result.after) is not Reason.NONE:
        return 4
    if rows is None:
        rows = range(len(result.columns["artifact_id"]))
    changed = False
    if not result.before.discovery_complete or not result.after.discovery_complete:
        return 4
    for row in rows:
        status = result.columns["status"][row]
        if (
            status == Status.UNKNOWN
            and result.columns["level"][row] == 0
            and result.columns["reason"][row] == Reason.NOT_CAPTURED
        ):
            continue
        if status in (Status.UNKNOWN, Status.INCOMPARABLE):
            return 4
        changed |= status in (Status.CHANGED, Status.ADDED, Status.REMOVED)
    return int(changed)


def _read_inputs(options):
    if options.config is not None:
        config = load_configuration(options.config)
        root = config.store
        protected = (options.config, root)
    else:
        root, protected = options.store, (options.store,)
    destination, companion = _destinations(options, protected)
    # Store construction creates directories; read commands must not create a store.
    if not all((root / name).is_dir() for name in ("snapshots", "staging")):
        raise FileNotFoundError(
            "Requested snapshot store does not exist or is incomplete"
        )
    return LocalSnapshotStore(root), destination, companion


def run_read(options) -> int:
    store, destination, companion = _read_inputs(options)
    common = {
        "limit": options.limit,
        "cursor": options.cursor,
        "max_label_bytes": options.max_label_bytes,
    }
    if options.operation == "lineage":
        captured = load_capture(store.open(options.snapshot))
        page = lineage_query(
            captured.index,
            options.selector,
            catalog=captured.catalog,
            evidence=captured.evidence,
            direction=options.direction,
            depth=options.depth,
            relations=options.relations,
            **common,
        )
        exit_code = (
            4
            if (
                page.availability is Availability.UNAVAILABLE
                or page.graph.coverage != "COMPLETE_WITHIN_SCOPE"
                or page.evidence_availability is Availability.UNAVAILABLE
            )
            else 0
        )
    else:
        before = load_capture(store.open(options.before))
        after = (
            before
            if options.before == options.after
            else load_capture(store.open(options.after))
        )
        if options.operation == "diff":
            result = compare(before.observations, after.observations)
            page = diff_query(
                result,
                options.selector,
                catalog=after.catalog,
                resolution=options.resolution,
                **common,
            )
            exit_code = _diff_exit(result, page, after.catalog)
        else:
            registry = (
                load_registry(store.open(options.registry_snapshot))
                if options.registry_snapshot
                else None
            )
            selected_impact = None
            if options.impact_from_id:
                divergence = divergence_candidates(
                    after.index, before.observations, after.observations
                )
                result = divergence.comparison
                selected_impact = impact(
                    after.index, options.impact_from_id, divergence=divergence
                )
            else:
                result = classify(before.observations, after.observations)
            page = integrity_query(
                result,
                registry=registry,
                impact_result=selected_impact,
                limit=options.limit,
                cursor=options.cursor,
            )
            exit_code = _comparison_exit(result)
    _emit_page(page, options, destination, companion)
    return exit_code


def _emit_payloads(text, metadata, options, destination, companion):
    if metadata is not None:
        if companion is None:
            raise ValueError("CSV output requires a companion path")
        emit_output(metadata, companion, overwrite=options.overwrite)
    emit_output(text, destination, overwrite=options.overwrite)


def _emit_page(page: QueryPage, options, destination, companion):
    text, metadata = _render(page, options)
    _emit_payloads(text, metadata, options, destination, companion)
