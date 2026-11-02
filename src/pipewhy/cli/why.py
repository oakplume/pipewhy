"""Explain captured changes using bounded evidence projections and explicit saves."""

from dataclasses import asdict
from typing import NamedTuple
from uuid import NAMESPACE_URL, uuid5

from pipewhy.cli.analysis import analyze_captures
from pipewhy.cli.bundle import CapturedBundle, load_capture
from pipewhy.cli.output import emit_output
from pipewhy.cli.read import _diff_exit, _read_inputs
from pipewhy.cli.registry import load_registry, save_registry
from pipewhy.compare import Availability
from pipewhy.export import (
    ConditionCounts,
    RegistryState,
    WhyResult,
    json_why_result,
    text_why_result,
)
from pipewhy.lineage import (
    CheckStatus,
    IncidentPolicy,
    IncidentRegistry,
    incident_observations,
    impact,
)
from pipewhy.query import (
    IncidentFilter,
    QueryReason,
    diff_query,
    incident_query,
    impact_query,
)
from pipewhy.query.paging import content_identity
from pipewhy.query.selectors import SelectionStatus
from pipewhy.lineage.incident_keys import IncidentObservations
from pipewhy.lineage.timing import EarliestResult
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata


class _IncidentInputs(NamedTuple):
    after: CapturedBundle
    ranking: EarliestResult
    incoming: IncidentObservations
    registry: IncidentRegistry
    identity: str
    before_metadata: SnapshotMetadata


def _base_registry(options, store, after):
    supplied = (
        IncidentPolicy(options.incident_window_ns, options.incident_clock)
        if options.incident_window_ns is not None
        else None
    )
    if options.registry_snapshot is None:
        if supplied is None:
            raise ValueError("New incident registry requires an explicit policy")
        return None, supplied
    snapshot = store.open(options.registry_snapshot)
    registry = load_registry(snapshot)
    source = after.snapshot.metadata
    if (
        snapshot.metadata.source_namespace,
        snapshot.metadata.scope,
        snapshot.metadata.context,
    ) != (source.source_namespace, source.scope, source.context):
        raise ValueError("Registry snapshot differs from the requested capture context")
    if supplied is not None and supplied != registry.policy:
        raise ValueError("Incident policy conflicts with registry snapshot")
    return registry, registry.policy


def _input_identity(before, after, incoming):
    columns = {
        "before_" + name: values for name, values in before.observations.columns.items()
    }
    columns.update(
        {"after_" + name: values for name, values in after.observations.columns.items()}
    )
    columns.update(
        {"incoming_" + name: values for name, values in incoming.columns.items()}
    )
    columns.update(
        zip(
            ("keys_payload", "keys_offsets", "keys_lengths"), incoming.keys, strict=True
        )
    )
    return content_identity(
        {
            "family": "cli-why-input-v1",
            "before": before.snapshot.metadata.to_dict(),
            "after": after.snapshot.metadata.to_dict(),
            "policy": asdict(incoming.policy),
            "declaration_version": after.index.graph.context.source_version,
        },
        columns,
    )


def _incident_inputs(options, store: LocalSnapshotStore) -> _IncidentInputs:
    before = load_capture(store.open(options.before))
    after = (
        before
        if options.before == options.after
        else load_capture(store.open(options.after))
    )
    ranking = analyze_captures(before, after)
    base, policy = _base_registry(options, store, after)
    incoming = incident_observations(ranking, policy)
    identity = _input_identity(before, after, incoming)
    registry = (
        base
        if base is not None
        else IncidentRegistry(
            uuid5(NAMESPACE_URL, "pipewhy.cli.transient-registry.v1:" + identity).hex,
            policy,
        )
    )
    registry = registry.register(incoming).registry
    return _IncidentInputs(
        after, ranking, incoming, registry, identity, before.snapshot.metadata
    )


def _registry_state(
    options, inputs: _IncidentInputs, availability: Availability
) -> RegistryState:
    saved_id = options.save_registry if availability is Availability.AVAILABLE else None
    persistence = (
        "saved"
        if saved_id is not None
        else "derived-unsaved" if options.registry_snapshot is not None else "transient"
    )
    return RegistryState(
        inputs.registry.registry_id,
        persistence,
        options.registry_snapshot,
        saved_id,
        inputs.registry.observation_count,
        inputs.registry.episode_count,
        inputs.identity,
    )


def run_why(options) -> int:
    store, destination, _ = _read_inputs(options)
    inputs = _incident_inputs(options, store)
    after, ranking, incoming, registry = (
        inputs.after,
        inputs.ranking,
        inputs.incoming,
        inputs.registry,
    )
    selection = (
        after.catalog.resolve(options.selector)
        if options.selector is not None
        else None
    )
    selected = selection.artifact_id if selection is not None else None
    comparison = diff_query(
        ranking.divergence.comparison,
        options.selector,
        catalog=after.catalog,
        limit=options.limit,
        max_label_bytes=options.max_label_bytes,
    )
    availability, reason = comparison.availability, comparison.reason
    incidents = exposure = conditions = None
    selected_checks = ()
    exit_code = _diff_exit(ranking.divergence.comparison, comparison, after.catalog)
    selection_known = selection is None or selection.status is SelectionStatus.FOUND
    if not selection_known:
        availability, reason, exit_code = (
            Availability.UNAVAILABLE,
            QueryReason.SELECTION_UNAVAILABLE,
            4,
        )
    else:
        selected_checks = tuple(
            check
            for check in ranking.divergence.checks
            if selected is None or selected in (check.source_id, check.target_id)
        )
        conditions = ConditionCounts(
            *(
                sum(check.status is status for check in selected_checks)
                for status in CheckStatus
            )
        )
        if conditions.unknown or conditions.incomparable:
            exit_code = 4
        elif conditions.failed:
            exit_code = max(exit_code, 1)
        incidents = incident_query(
            registry,
            IncidentFilter(
                source_namespace=after.snapshot.metadata.source_namespace,
                scope=after.snapshot.metadata.scope,
                artifact_id=selected,
            ),
            sources=(incoming,),
            limit=options.limit,
            cursor=options.cursor,
            event_limit=options.event_limit,
            support_limit=options.support_limit,
            max_key_bytes=options.max_key_bytes,
        )
        roots = (
            (selected,)
            if selected is not None
            else ranking.divergence.candidates["artifact_id"]
        )
        exposure = impact_query(
            impact(after.index, roots, divergence=ranking.divergence),
            catalog=after.catalog,
            limit=options.limit,
            max_label_bytes=options.max_label_bytes,
            start_limit=options.limit,
        )
        for page in (incidents, exposure):
            if page.availability is Availability.UNAVAILABLE:
                availability, reason, exit_code = page.availability, page.reason, 4
    state = _registry_state(options, inputs, availability)
    result = WhyResult(
        availability,
        reason,
        selected,
        selection,
        comparison,
        incidents,
        exposure,
        ranking.status,
        len(ranking.divergence.candidates["artifact_id"]),
        len(ranking.earliest_candidate_indices),
        "captured graph" if selection is None else "edges touching selected artifact",
        conditions,
        state,
        checks=selected_checks[: options.support_limit],
        check_limit=options.support_limit,
        checks_truncated=len(selected_checks) > options.support_limit,
    )
    text = (
        json_why_result(result)
        if options.format == "json"
        else text_why_result(
            result,
            width=options.width,
            ascii_only=options.ascii_only,
            max_bytes=options.max_output_bytes,
        )
    )
    if state.saved_snapshot_id is not None:
        save_registry(
            registry,
            store,
            after.snapshot.metadata,
            state.saved_snapshot_id,
            parent_id=options.registry_snapshot,
        )
    emit_output(text, destination, overwrite=options.overwrite)
    return exit_code
