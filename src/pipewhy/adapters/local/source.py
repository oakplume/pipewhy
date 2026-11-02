from array import array
from dataclasses import dataclass
from decimal import Decimal
from itertools import batched
import json
from pathlib import Path
from typing import NamedTuple

from pipewhy.adapters.contracts import Columns, Discovery, LineageResult
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import (
    NULL_ID,
    validate_columns,
    validate_payloads,
    validate_relationships,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.scalars import encode_value

NAMESPACE = "pipewhy.local.fixture.v1"
SOURCE_VERSIONS = ("baseline-v1", "mutation-v1", "missing-v1")


@dataclass(frozen=True)
class Capabilities:
    schema_version: str = "1.0"
    consistency: str = "captured-immutable-version"
    historical_reads: bool = True
    scalar_types: tuple[str, ...] = ("int", "decimal")
    lineage: str = "explicit-within-scope"
    failure_injection: bool = True


class ValueBatch(NamedTuple):
    record_ids: array[int]
    columns: Columns


class ReadResult(NamedTuple):
    namespace: str
    artifact_id: int
    source_version: str
    profile_id: str
    status: str
    reason: str | None
    expected_records: int | None
    returned_records: int
    batches: tuple[ValueBatch, ...]


def _word(value: object) -> int:
    if type(value) is str and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or not 0 <= value <= NULL_ID:
        raise ValueError("Fixture integer words must be exact uint64 values")
    return value


def _identifier(value: int) -> None:
    if type(value) is not int or not 0 <= value < NULL_ID:
        raise ValueError("IDs must be non-sentinel uint64 integers")


def _batch_size(value: int) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError("Batch size must be a positive integer")


def _columns(table: str, raw) -> Columns:
    columns = {
        name: array(
            "B" if name in ("kind_id", "relation_id") else "Q", map(_word, values)
        )
        for name, values in raw.items()
    }
    validate_columns(table, columns)
    return columns


def _select(columns: Columns, indices) -> Columns:
    return {
        name: array(values.typecode, (values[index] for index in indices))
        for name, values in columns.items()
    }


class LocalFixtureAdapter:
    """Capture validated C4 fixture inputs once; all results own their output buffers."""

    def __init__(self, directory: str | Path) -> None:
        directory = Path(directory)

        def load(name):
            return json.loads((directory / f"{name}.json").read_text(encoding="utf-8"))

        baseline = load("baseline")
        if baseline["namespace"] != NAMESPACE or baseline["schema_version"] != "1.0":
            raise ValueError("Unsupported local fixture namespace or schema")
        self._labels = LabelDictionary()
        for label in baseline["labels"]:
            self._labels.intern(label)
        if len(self._labels) != len(baseline["labels"]):
            raise ValueError("Fixture labels must be unique")
        self._artifacts = _columns("artifacts", baseline["artifacts"])
        validate_relationships(
            "artifacts",
            self._artifacts,
            reference_ids={"name_ids": array("Q", range(len(self._labels)))},
        )
        if self._artifacts["artifact_id"].tolist() != list(range(5)) or self._artifacts[
            "kind_id"
        ].tolist() != [0, 1, 1, 1, 1]:
            raise ValueError("C4 fixture requires root and four ordered datasets")
        if self._artifacts["parent_id"].tolist() != [NULL_ID, 0, 0, 0, 0]:
            raise ValueError("C4 dataset parents must be the fixture root")
        if baseline["field_ids"] != [0, 1]:
            raise ValueError("C4 fixture requires row_id and amount fields")

        raw = baseline["values"]
        expected = {"value_id", "artifact_id", "record_id", "field_id", "type", "value"}
        if set(raw) != expected or len({len(values) for values in raw.values()}) != 1:
            raise ValueError("Fixture value columns must be exact and aligned")
        for name in ("value_id", "artifact_id", "record_id", "field_id"):
            raw[name] = list(map(_word, raw[name]))
        self._record_ids = array("Q", map(_word, raw["record_id"]))
        keys = list(
            zip(raw["artifact_id"], self._record_ids, raw["field_id"], strict=True)
        )
        if keys != sorted(keys) or len(set(keys)) != len(keys):
            raise ValueError(
                "Fixture values must have unique ordered artifact/record/field keys"
            )
        for pair in batched(range(len(keys)), 2):
            if len(pair) != 2:
                raise ValueError("Each record must have two fields")
            left, right = pair
            if keys[left][:2] != keys[right][:2] or [keys[left][2], keys[right][2]] != [
                0,
                1,
            ]:
                raise ValueError("Each record must have row_id and amount fields")
            if (
                raw["type"][left] != "int"
                or int(raw["value"][left]) != self._record_ids[left]
            ):
                raise ValueError("Record key must match the typed row_id field")

        mutation, missing = load("mutation"), load("missing")
        versions = (
            (baseline, "baseline-v1", 0),
            (mutation, "mutation-v1", 1),
            (missing, "missing-v1", 2),
        )
        for document, name, identifier in versions:
            if (
                document["source_version"] != name
                or type(document["source_version_id"]) is not int
                or document["source_version_id"] != identifier
            ):
                raise ValueError("Unsupported local fixture version identity")
        if (
            mutation["base_version"] != "baseline-v1"
            or missing["base_version"] != "baseline-v1"
        ):
            raise ValueError("Fixture delta must reference the retained baseline")
        changed = {name: values.copy() for name, values in raw.items()}
        changed_ids = set()
        for change in mutation["changes"]:
            identifier = _word(change["value_id"])
            if identifier in changed_ids:
                raise ValueError("Duplicate mutation value ID")
            changed_ids.add(identifier)
            index = raw["value_id"].index(identifier)
            for key in ("artifact_id", "record_id", "field_id", "type"):
                if key != "type":
                    change[key] = _word(change[key])
                if change[key] != raw[key][index]:
                    raise ValueError("Mutation must retain value identity and type")
            if change["field_id"] != 1:
                raise ValueError("Fixture mutations may change only amount fields")
            if change["before"] != raw["value"][index]:
                raise ValueError("Mutation before-value does not match baseline")
            changed["value"][index] = change["after"]
        self._values = {
            (version, profile): self._encode(raw_values, profile)
            for version, raw_values in (
                ("baseline-v1", raw),
                ("mutation-v1", changed),
                ("missing-v1", raw),
            )
            for profile in Profile
        }
        self._failures = array("Q")
        for failure in missing["failures"]:
            artifact = _word(failure["artifact_id"])
            expected_count = raw["artifact_id"].count(artifact) // 2
            if (
                artifact not in (1, 2, 3, 4)
                or artifact in self._failures
                or failure["reason"] != "INJECTED_READ_FAILURE"
                or type(failure["expected_records"]) is not int
                or failure["expected_records"] != expected_count
            ):
                raise ValueError("Invalid injected-failure evidence")
            self._failures.append(artifact)

        lineage, transforms = load("lineage"), load("transform")
        for entries, key in (
            (lineage["evidence"], "evidence_id"),
            (transforms["transforms"], "transform_id"),
        ):
            identities = [_word(entry[key]) for entry in entries]
            if len(set(identities)) != len(identities) or NULL_ID in identities:
                raise ValueError("Metadata identities must be unique non-sentinel IDs")
        for entry in lineage["evidence"]:
            if (
                entry["kind"] not in ("declared-copy", "declared-transform")
                or type(entry["description"]) is not str
                or not entry["description"]
            ):
                raise ValueError("Invalid lineage evidence metadata")
        for entry in transforms["transforms"]:
            if (
                (
                    entry["name"],
                    entry["source_unit"],
                    entry["target_unit"],
                    _word(entry["key_field_id"]),
                    _word(entry["amount_field_id"]),
                )
                != ("cents_to_dollars_v1", "cents", "dollars", 0, 1)
                or type(entry["integer_factor"]) is not int
                or entry["integer_factor"] != 100
                or type(entry["invariant"]) is not str
                or not entry["invariant"]
            ):
                raise ValueError("Unsupported fixture transform declaration")
        self._edges = _columns("edges", lineage["edges"])
        validate_relationships(
            "edges",
            self._edges,
            reference_ids={
                "artifact_ids": self._artifacts["artifact_id"],
                "evidence_ids": array(
                    "Q", (_word(entry["evidence_id"]) for entry in lineage["evidence"])
                ),
                "transform_ids": array(
                    "Q",
                    (
                        _word(entry["transform_id"])
                        for entry in transforms["transforms"]
                    ),
                ),
            },
        )
        self._evidence = json.dumps(lineage["evidence"], ensure_ascii=False).encode(
            "utf-8"
        )
        self._transforms = json.dumps(
            transforms["transforms"], ensure_ascii=False
        ).encode("utf-8")

    def _encode(self, raw, profile: Profile) -> Columns:
        columns = {
            name: array("Q", map(_word, raw[name]))
            for name in ("value_id", "artifact_id", "field_id")
        }
        columns.update(
            type_id=array("B"),
            payload_offset=array("Q"),
            payload_length=array("Q"),
            payload_words=array("Q"),
        )
        for artifact, field, kind, value in zip(
            raw["artifact_id"], raw["field_id"], raw["type"], raw["value"], strict=True
        ):
            if type(value) is not str:
                raise TypeError("Fixture scalar values must be typed strings")
            if kind == "int":
                scalar = int(value)
            elif kind == "decimal":
                scalar = Decimal(value)
            else:
                raise TypeError(f"Unsupported local fixture scalar type: {kind}")
            if kind != ("decimal" if artifact == 3 and field == 1 else "int"):
                raise ValueError("Scalar type conflicts with fixture field schema")
            encoded = encode_value(scalar, profile=profile)
            columns["type_id"].append(encoded.kind)
            columns["payload_offset"].append(len(columns["payload_words"]))
            columns["payload_length"].append(len(encoded.words))
            columns["payload_words"].extend(encoded.words)
        count = len(columns["value_id"])
        columns["validity_bitmap"] = array(
            "Q", ((1 << min(64, count - offset)) - 1 for offset in range(0, count, 64))
        )
        validate_relationships(
            "values",
            columns,
            reference_ids={
                "artifact_ids": array("Q", [1, 2, 3, 4]),
                "field_ids": array("Q", [0, 1]),
            },
        )
        validate_payloads("values", columns)
        return columns

    def capabilities(self) -> Capabilities:
        return Capabilities()

    def _scope(self, scope: int) -> array[int]:
        _identifier(scope)
        if scope not in self._artifacts["artifact_id"]:
            raise ValueError("Unknown fixture discovery scope")
        return array("Q", range(5) if scope == 0 else [scope])

    def discover(self, scope: int = 0, *, batch_size: int = 1024) -> Discovery:
        _batch_size(batch_size)
        scoped = self._scope(scope)
        batches = tuple(
            _select(self._artifacts, indices) for indices in batched(scoped, batch_size)
        )
        return Discovery(
            NAMESPACE, scope, batches, self._labels.export_arrays(), "COMPLETE"
        )

    def read(
        self,
        artifact_id: int,
        source_version: str,
        *,
        profile: Profile | str = Profile.STRICT,
        batch_size: int = 1024,
    ) -> ReadResult:
        _identifier(artifact_id)
        _batch_size(batch_size)
        profile = Profile(profile)
        reason = None
        expected = None
        if source_version not in SOURCE_VERSIONS:
            reason = "UNKNOWN_VERSION"
        elif artifact_id not in self._artifacts["artifact_id"]:
            reason = "ARTIFACT_NOT_FOUND"
        elif artifact_id == 0:
            reason = "NOT_DATASET"
        else:
            columns = self._values[source_version, profile]
            indices = [
                i
                for i, artifact in enumerate(columns["artifact_id"])
                if artifact == artifact_id
            ]
            expected = len(indices) // 2
            if source_version == "missing-v1" and artifact_id in self._failures:
                reason = "INJECTED_READ_FAILURE"
            else:
                batches = tuple(
                    self._value_batch(columns, group)
                    for group in batched(indices, batch_size * 2)
                )
                return ReadResult(
                    NAMESPACE,
                    artifact_id,
                    source_version,
                    profile.identity,
                    "COMPLETE",
                    None,
                    expected,
                    expected,
                    batches,
                )
        return ReadResult(
            NAMESPACE,
            artifact_id,
            source_version,
            profile.identity,
            "UNAVAILABLE",
            reason,
            expected,
            0,
            (),
        )

    def _value_batch(self, columns: Columns, indices: tuple[int, ...]) -> ValueBatch:
        selected = _select(
            {
                name: values
                for name, values in columns.items()
                if name not in ("payload_words", "validity_bitmap")
            },
            indices,
        )
        payload = array("Q")
        for row, index in enumerate(indices):
            offset, length = (
                columns["payload_offset"][index],
                columns["payload_length"][index],
            )
            selected["payload_offset"][row] = len(payload)
            payload.extend(columns["payload_words"][offset : offset + length])
        selected["payload_words"] = payload
        selected["validity_bitmap"] = array(
            "Q",
            (
                (1 << min(64, len(indices) - offset)) - 1
                for offset in range(0, len(indices), 64)
            ),
        )
        return ValueBatch(
            array("Q", (self._record_ids[index] for index in indices[::2])), selected
        )

    def lineage(self, scope: int = 0) -> LineageResult:
        scoped = self._scope(scope)
        indices = [
            i
            for i, (source, target) in enumerate(
                zip(self._edges["source_id"], self._edges["target_id"])
            )
            if source in scoped and target in scoped
        ]
        return LineageResult(
            NAMESPACE,
            _select(self._edges, indices),
            self._evidence,
            self._transforms,
            "COMPLETE_WITHIN_SCOPE",
        )
