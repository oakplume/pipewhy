"""Shared pinned catalog bindings and bounded names for selected artifact rows."""

from array import array
from typing import NamedTuple

from pipewhy.compare.context import RESOLUTIONS
from pipewhy.compare.drill import Availability
from pipewhy.model.tables import NULL_ID
from pipewhy.query.names import SelectedNames, empty_names, select_names
from pipewhy.query.selectors import ArtifactCatalog


def bind_comparison_catalog(result, catalog):
    if catalog is None:
        return
    if type(catalog) is not ArtifactCatalog:
        raise TypeError("Comparison names require an ArtifactCatalog or None")
    metadata = catalog.metadata
    contexts = tuple(
        context
        for context in (result.before, result.after)
        if context.snapshot_id == metadata.snapshot_id
    )
    if not contexts or any(
        context.source_namespace != metadata.source_namespace
        or context.source_version != metadata.source_version
        or context.scope != metadata.scope
        or context.fingerprint != metadata.context
        or RESOLUTIONS[context.resolution] > RESOLUTIONS[metadata.resolution]
        for context in contexts
    ):
        raise ValueError("Name catalog does not bind a pinned comparison context")


def bind_graph_catalog(context, catalog):
    if catalog is None:
        return
    if type(catalog) is not ArtifactCatalog:
        raise TypeError("Graph names require an ArtifactCatalog or None")
    if (
        catalog.metadata.source_namespace != context.source_namespace
        or catalog.metadata.scope != context.scope
        or (
            context.snapshot_id is not None
            and catalog.metadata.snapshot_id != context.snapshot_id
        )
    ):
        raise ValueError("Name catalog differs from graph scope/snapshot binding")


class ArtifactNameSelection(NamedTuple):
    identifiers: memoryview
    names: SelectedNames | None
    availability: Availability
    missing_count: int


def artifact_names(catalog, identifiers, budget) -> ArtifactNameSelection:
    name_ids = array("Q")
    for identifier in identifiers:
        row = catalog._position(identifier) if catalog is not None else NULL_ID
        name_ids.append(
            catalog.columns["name_id"][row]
            if catalog is not None and row != NULL_ID
            else NULL_ID
        )
    names = (
        select_names(catalog, (value for value in name_ids if value != NULL_ID), budget)
        if catalog is not None
        else empty_names()
    )
    missing = sum(identifier == NULL_ID for identifier in name_ids)
    return ArtifactNameSelection(
        memoryview(name_ids.tobytes()).cast("Q"),
        names,
        (
            Availability.AVAILABLE
            if catalog is not None and missing == 0 and names is not None
            else Availability.UNAVAILABLE
        ),
        missing,
    )
