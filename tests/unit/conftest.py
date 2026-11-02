import os
import json
from zipfile import ZipFile

# Unit coverage traces GPU kernel Python; real-device qualification is a separate suite.
os.environ["NUMBA_ENABLE_CUDASIM"] = "1"

from tests.helpers.query_pages import consumer_queries
from tests.helpers.cuda_kernels import simulation
from array import array
from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.compare.context import ComparisonContext
from pipewhy.compare.observations import ArtifactObservations, BYTE_COLUMNS, ROW_COLUMNS
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.model.labels import LabelDictionary
from pipewhy.query import ArtifactCatalog
from pipewhy.snapshots import SnapshotMetadata
from pipewhy.lineage import (
    LineageContext,
    LineageGraph,
    LineageIndex,
    ObservationWindows,
    IncidentPolicy,
    divergence_candidates,
    incident_observations,
    rank_earliest,
)
from pipewhy.lineage.timing import WINDOW_COLUMNS
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import EncodedRecord, encode_record


@pytest.fixture
def comparison_context():
    return ComparisonContext(
        "a" * 32,
        "fixture",
        "baseline-v1",
        "all",
        FingerprintContext(sha256(b"field 0 uint64").hexdigest()),
        "dataset",
        True,
    )


@pytest.fixture
def after_context(comparison_context):
    return replace(
        comparison_context, snapshot_id="b" * 32, source_version="mutation-v1"
    )


@pytest.fixture
def observation_columns(comparison_context):
    def build(rows, *, context=None):
        context = comparison_context if context is None else context
        columns = {
            name: array("B" if name in BYTE_COLUMNS else "Q") for name in ROW_COLUMNS
        }
        columns["fingerprint_words"] = array("Q")
        for index, row in enumerate(rows):
            level = row.get("level", 1)
            status = row.get("status", 0 if level == 0 else 1)
            observation = row.get(
                "observation", NULL_ID if level == 0 or status == 0 else 100 + index
            )
            timestamp = row.get("time", 0 if observation == NULL_ID else 1000 + index)
            payload = array("Q")
            if status == 1:
                if "wire" in row:
                    payload = array("Q", row["wire"])
                else:
                    profile = (
                        Profile.LOGICAL
                        if context.fingerprint.profile_id == Profile.LOGICAL.identity
                        else Profile.STRICT
                    )
                    normalized = encode_record(
                        [(0, row.get("value", 42))], profile=profile
                    )
                    # Opaque-policy cases bind valid C2 words to a distinct advertised identity.
                    normalized = EncodedRecord(
                        context.fingerprint.profile_id, normalized.words
                    )
                    records = [] if row.get("empty", False) else [normalized]
                    state = fingerprint(
                        records,
                        context.fingerprint,
                        start=(
                            row.get("start", 0)
                            if context.fingerprint.mode is Mode.ORDERED
                            else 0
                        ),
                    )
                    payload = state.words
            columns["artifact_id"].append(row["id"])
            columns["parent_id"].append(row.get("parent", NULL_ID))
            columns["level"].append(level)
            columns["observation_id"].append(observation)
            columns["observed_at_ns"].append(timestamp)
            columns["observation_status"].append(status)
            columns["read_complete"].append(row.get("complete", int(status == 1)))
            columns["fingerprint_offset"].append(len(columns["fingerprint_words"]))
            columns["fingerprint_length"].append(len(payload))
            columns["fingerprint_words"].extend(payload)
        return columns

    return build


@pytest.fixture
def observations(observation_columns, comparison_context):
    def build(rows, *, context=None):
        context = comparison_context if context is None else context
        return ArtifactObservations(context, observation_columns(rows, context=context))

    return build


@pytest.fixture
def lineage_graph():
    def build(identifiers, edges, *, context=None):
        columns = {
            name: array(
                "B" if name == "relation_id" else "Q", (row[index] for row in edges)
            )
            for index, name in enumerate(
                (
                    "edge_id",
                    "source_id",
                    "target_id",
                    "relation_id",
                    "evidence_id",
                    "transform_id",
                )
            )
        }
        return LineageGraph(
            (
                LineageContext(
                    "fixture", "declarations-v1", "all", "COMPLETE_WITHIN_SCOPE"
                )
                if context is None
                else context
            ),
            array("Q", identifiers),
            columns,
            evidence_ids=array("Q", [0]),
            transform_ids=array("Q", [0]),
        )

    return build


@pytest.fixture
def timed_candidates(lineage_graph, observations, after_context):
    def build(intervals, *, clocks=("capture-clock",), context=None):
        context = after_context if context is None else context
        before = observations(
            [{"id": index, "value": 1} for index in range(len(intervals))],
            context=replace(
                context, snapshot_id="a" * 32, source_version="baseline-v1"
            ),
        )
        after = observations(
            [
                {
                    "id": index,
                    "value": 2,
                    "observation": 100 + index,
                    "time": (start + finish) // 2 if valid else 0,
                }
                for index, (start, finish, _, valid) in enumerate(intervals)
            ],
            context=context,
        )
        graph = lineage_graph(
            range(len(intervals)),
            [],
            context=LineageContext(
                context.source_namespace,
                "declarations-v1",
                context.scope,
                "COMPLETE_WITHIN_SCOPE",
            ),
        )
        result = divergence_candidates(LineageIndex(graph), before, after)
        rows = [
            (100 + index, *intervals[index])
            for index in reversed(range(len(intervals)))
        ]
        columns = {
            name: array("Q", (row[index] for row in rows))
            for index, name in enumerate(WINDOW_COLUMNS)
        }
        return result, ObservationWindows(
            context.snapshot_id, columns, clock_domains=clocks
        )

    return build


@pytest.fixture
def incident_source(timed_candidates, after_context):
    def build(
        sequence,
        start=0,
        finish=None,
        *,
        known=True,
        clock="capture-clock",
        context=None,
        policy=None,
    ):
        policy = IncidentPolicy(10, "capture-clock") if policy is None else policy
        finish = start if finish is None else finish
        context = replace(
            after_context if context is None else context,
            snapshot_id=f"{sequence:032x}",
            source_version=f"capture-{sequence}",
        )
        interval = (
            (start, finish, 0 if clock is not None else NULL_ID, 1)
            if known
            else (0, 0, NULL_ID, 0)
        )
        divergence, windows = timed_candidates(
            [interval], context=context, clocks=() if clock is None else (clock,)
        )
        return incident_observations(rank_earliest(divergence, windows), policy)

    return build


@pytest.fixture
def catalog_inputs(comparison_context):
    def build(rows):
        names = LabelDictionary()
        columns = {
            "artifact_id": array("Q"),
            "parent_id": array("Q"),
            "kind_id": array("B"),
            "name_id": array("Q"),
        }
        for identifier, parent, name in rows:
            for key, value in zip(
                columns, (identifier, parent, 0, names.intern(name)), strict=True
            ):
                columns[key].append(value)
        metadata = SnapshotMetadata(
            comparison_context.snapshot_id,
            "fixture",
            "baseline-v1",
            "captured-immutable-version",
            "all",
            1,
            2,
            comparison_context.fingerprint,
            "dataset",
            "COMPLETE",
            0,
            0,
        )
        return metadata, columns, names.export_arrays()

    return build


@pytest.fixture
def catalog(catalog_inputs):
    def build(rows, *, complete=True, changes=None):
        metadata, columns, names = catalog_inputs(rows)
        if changes is not None:
            metadata = replace(metadata, **changes)
        return ArtifactCatalog(metadata, columns, names, discovery_complete=complete)

    return build


@pytest.fixture
def release_bundle(tmp_path):
    directory = tmp_path / "packages"
    directory.mkdir()
    wheel = directory / "pipewhy-0.1.0.dev0-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        archive.writestr(
            "pipewhy-0.1.0.dev0.dist-info/METADATA",
            "Metadata-Version: 2.4\nName: pipewhy\nVersion: 0.1.0.dev0\n",
        )
    manifest = {
        "schema": 1,
        "version": "0.1.0.dev0",
        "source_digest": "a" * 64,
        "files": {wheel.name: sha256(wheel.read_bytes()).hexdigest()},
    }
    payload = json.dumps(manifest).encode()
    (directory / "release-manifest.json").write_bytes(payload)
    return directory, manifest, sha256(payload).hexdigest()
