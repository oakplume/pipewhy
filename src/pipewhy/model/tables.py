"""Schema 1.0 flat column layouts and structural validation."""

from collections.abc import Buffer, Mapping
from array import array
from bisect import bisect_left
from dataclasses import dataclass
from types import MappingProxyType

from pipewhy.model.arrays import IntegerView

SCHEMA_VERSION = "1.0"
NULL_ID = 2**64 - 1


@dataclass(frozen=True)
class TableSchema:
    columns: tuple[str, ...]
    codes: tuple[str, ...] = ()
    auxiliary: tuple[str, ...] = ()


TABLE_SCHEMAS = MappingProxyType(
    {
        "artifacts": TableSchema(
            ("artifact_id", "parent_id", "kind_id", "name_id"), ("kind_id",)
        ),
        "values": TableSchema(
            (
                "value_id",
                "artifact_id",
                "field_id",
                "type_id",
                "payload_offset",
                "payload_length",
            ),
            ("type_id",),
            ("payload_words", "validity_bitmap"),
        ),
        "observations": TableSchema(
            (
                "observation_id",
                "artifact_id",
                "snapshot_id",
                "observed_at_ns",
                "status_id",
                "policy_id",
                "algorithm_id",
                "fingerprint_offset",
                "fingerprint_length",
            ),
            ("status_id",),
            ("fingerprint_words",),
        ),
        "edges": TableSchema(
            (
                "edge_id",
                "source_id",
                "target_id",
                "relation_id",
                "evidence_id",
                "transform_id",
            ),
            ("relation_id",),
        ),
        "incidents": TableSchema(
            (
                "incident_id",
                "artifact_id",
                "observation_id",
                "reason_id",
                "evidence_id",
                "grouping_policy_id",
            ),
            ("reason_id",),
        ),
    }
)


def validate_columns(
    table: str, columns: Mapping[str, Buffer], *, version: str = SCHEMA_VERSION
) -> dict[str, IntegerView]:
    """Borrow structural views; relationships and payload bounds need separate checks."""
    if version != SCHEMA_VERSION:
        raise ValueError(f"Unsupported schema version: {version}")
    if table not in TABLE_SCHEMAS:
        raise ValueError(f"Unknown table: {table}")
    schema = TABLE_SCHEMAS[table]
    expected = set(schema.columns + schema.auxiliary)
    if set(columns) != expected:
        raise ValueError(
            f"Invalid {table} columns: missing={sorted(expected - set(columns))}, "
            f"unexpected={sorted(set(columns) - expected)}"
        )
    views = {}
    for name in schema.columns + schema.auxiliary:
        view = IntegerView(columns[name])
        dtype = "uint8" if name in schema.codes else "uint64"
        if view.dtype != dtype:
            raise TypeError(f"{table}.{name} requires {dtype}, got {view.dtype}")
        views[name] = view
    length = views[schema.columns[0]].length
    if any(views[name].length != length for name in schema.columns):
        raise ValueError(f"{table} row columns have different lengths")
    return views


REFERENCE_COLUMNS = {
    "artifacts": (("name_id", "name_ids"),),
    "values": (("artifact_id", "artifact_ids"), ("field_id", "field_ids")),
    "observations": (
        ("artifact_id", "artifact_ids"),
        ("snapshot_id", "snapshot_ids"),
        ("policy_id", "policy_ids"),
        ("algorithm_id", "algorithm_ids"),
    ),
    "edges": (
        ("source_id", "artifact_ids"),
        ("target_id", "artifact_ids"),
        ("evidence_id", "evidence_ids"),
        ("transform_id", "transform_ids"),
    ),
    "incidents": (
        ("artifact_id", "artifact_ids"),
        ("observation_id", "observation_ids"),
        ("evidence_id", "evidence_ids"),
        ("grouping_policy_id", "grouping_policy_ids"),
    ),
}


def _sorted_ids(view: IntegerView) -> array[int]:
    ids = array("Q", sorted(view.buffer))
    if ids and ids[-1] == NULL_ID:
        raise ValueError("Identity columns cannot contain the null sentinel")
    if any(ids[index] == ids[index - 1] for index in range(1, len(ids))):
        raise ValueError("Identity columns cannot contain duplicate IDs")
    return ids


def _position(ids: array[int], value: int) -> int:
    index = bisect_left(ids, value)
    if index == len(ids) or ids[index] != value:
        raise ValueError(f"Dangling reference: {value}")
    return index


def _reference_view(source: Buffer) -> IntegerView:
    view = IntegerView(source)
    if view.dtype != "uint64":
        raise TypeError("Reference contexts require uint64 columns")
    return view


def validate_relationships(
    table: str, columns: Mapping[str, Buffer], *, reference_ids: Mapping[str, Buffer]
) -> None:
    """Check IDs against explicit contexts; do not infer external identity from ranges."""
    views = validate_columns(table, columns)
    identities = _sorted_ids(views[TABLE_SCHEMAS[table].columns[0]])
    for column, context in REFERENCE_COLUMNS[table]:
        values = views[column].buffer
        nullable = table == "edges" and column == "transform_id"
        required = any(value != NULL_ID or not nullable for value in values)
        if not required:
            continue
        if context not in reference_ids:
            raise ValueError(f"Missing reference context: {context}")
        valid = _sorted_ids(_reference_view(reference_ids[context]))
        for value in values:
            if nullable and value == NULL_ID:
                continue
            _position(valid, value)
    if table == "artifacts":
        _validate_parents(views, identities)
    if table == "edges":
        for relation, transform in zip(
            views["relation_id"].buffer, views["transform_id"].buffer
        ):
            if relation not in (0, 1, 2):
                raise ValueError(f"Unknown lineage relation code: {relation}")
            if (relation == 0 and transform != NULL_ID) or (
                relation == 1 and transform == NULL_ID
            ):
                raise ValueError(
                    "Copy/transform relation has incompatible transform reference"
                )
    if table == "incidents" and identities:
        _validate_incident_artifacts(views, reference_ids)


def _validate_parents(views: Mapping[str, IntegerView], identities: array[int]) -> None:
    order = sorted(range(len(identities)), key=views["artifact_id"].buffer.__getitem__)
    parents = array("Q", (views["parent_id"].buffer[index] for index in order))
    indices = array(
        "Q",
        (
            NULL_ID if parent == NULL_ID else _position(identities, parent)
            for parent in parents
        ),
    )
    _validate_parent_indices(indices, "Artifact containment has a parent cycle")


def _validate_parent_indices(parents: array[int], message: str) -> None:
    """Check a validated row-index vector; external/root parents use NULL_ID."""
    states = bytearray(len(parents))
    for start in range(len(parents)):
        current = start
        path = array("Q")
        while current != NULL_ID and states[current] == 0:
            states[current] = 1
            path.append(current)
            current = parents[current]
        if current != NULL_ID and states[current] == 1:
            raise ValueError(message)
        for index in path:
            states[index] = 2


def _validate_incident_artifacts(
    views: Mapping[str, IntegerView], reference_ids: Mapping[str, Buffer]
) -> None:
    if "observation_artifact_ids" not in reference_ids:
        raise ValueError("Missing reference context: observation_artifact_ids")
    observation_ids = _reference_view(reference_ids["observation_ids"])
    artifact_ids = _reference_view(reference_ids["observation_artifact_ids"])
    if observation_ids.length != artifact_ids.length:
        raise ValueError("Observation ID and artifact context lengths differ")
    order = sorted(
        range(observation_ids.length), key=observation_ids.buffer.__getitem__
    )
    sorted_observations = _sorted_ids(observation_ids)
    sorted_artifacts = array("Q", (artifact_ids.buffer[index] for index in order))
    for observation, artifact in zip(
        views["observation_id"].buffer, views["artifact_id"].buffer
    ):
        if sorted_artifacts[_position(sorted_observations, observation)] != artifact:
            raise ValueError("Incident artifact differs from its observation artifact")


def validate_payloads(table: str, columns: Mapping[str, Buffer]) -> None:
    """Validate word offsets, capture states and little-endian validity bitmaps."""
    views = validate_columns(table, columns)
    if table == "values":
        _validate_slices(views, "payload")
        count = views["value_id"].length
        bitmap = views["validity_bitmap"].buffer
        if len(bitmap) != (count + 63) // 64:
            raise ValueError("Validity bitmap word count does not match rows")
        remainder = count % 64
        if remainder and bitmap[-1] >> remainder:
            raise ValueError("Validity bitmap has nonzero tail padding")
        for index, length in enumerate(views["payload_length"].buffer):
            present = (bitmap[index // 64] >> (index % 64)) & 1
            if not present and length != 0:
                raise ValueError("Null values cannot carry a payload")
    if table == "observations":
        _validate_slices(views, "fingerprint")
        for status, length in zip(
            views["status_id"].buffer, views["fingerprint_length"].buffer
        ):
            if status not in (0, 1, 2):
                raise ValueError(f"Unknown observation status: {status}")
            if (status == 1) != (length > 0):
                raise ValueError("Capture state does not match fingerprint length")


def _validate_slices(views: Mapping[str, IntegerView], prefix: str) -> None:
    capacity = views[f"{prefix}_words"].length
    for offset, length in zip(
        views[f"{prefix}_offset"].buffer, views[f"{prefix}_length"].buffer
    ):
        if offset > capacity or length > capacity - offset:
            raise ValueError(f"{prefix} slice exceeds word storage")
