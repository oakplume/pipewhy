from array import array
from collections.abc import Buffer
import base64
import json
from pathlib import Path
import shutil
import subprocess

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.export import dot_result, json_result
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.lineage import LineageContext, LineageGraph, LineageIndex
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID
from pipewhy.query import ArtifactCatalog, ArtifactSelector, lineage_query
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata

GRAPHVIZ = shutil.which("dot")
pytestmark = pytest.mark.skipif(
    GRAPHVIZ is None, reason="Graphviz not installed; Linux CI installs and verifies it"
)


@pytest.mark.parametrize("parallel_cycle", [False, True])
def test_graphviz_parses_reopened_selected_edges_and_literal_escaped_names(
    tmp_path, parallel_cycle
):
    assert GRAPHVIZ is not None
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    discovery = adapter.discover()
    captured = adapter.lineage()
    labels = LabelDictionary()
    for name in (
        "fixture",
        'A"\\N\né',
        "",
        'x"]; }\n"artifact_900" -> "artifact_901"; //',
        "D\\G",
    ):
        labels.intern(name)
    payload, offsets, lengths = labels.export_arrays()
    graph_columns = {
        name: array("B" if name == "relation_id" else "Q", values)
        for name, values in captured.edges.items()
    }
    if parallel_cycle:
        for edge in (
            (3, 1, 2, 0, 0, NULL_ID),
            (4, 2, 1, 0, 0, NULL_ID),
            (5, 1, 1, 0, 0, NULL_ID),
        ):
            for name, value in zip(graph_columns, edge, strict=True):
                graph_columns[name].append(value)
    metadata = SnapshotMetadata(
        "a" * 32,
        captured.namespace,
        "baseline-v1",
        "immutable-test-inventory",
        "0",
        1,
        2,
        FingerprintContext("0" * 64),
        "dataset",
        "COMPLETE",
        0,
        0,
    )
    artifacts = discovery.batches[0]
    arrays: dict[str, Buffer] = {
        "artifact_" + name: values for name, values in artifacts.items()
    }
    arrays.update({"edge_" + name: values for name, values in graph_columns.items()})
    arrays.update(names_payload=payload, names_offsets=offsets, names_lengths=lengths)
    store = LocalSnapshotStore(tmp_path)
    store.publish(metadata, arrays)
    reopened = store.open("a" * 32)
    catalog = ArtifactCatalog(
        reopened.metadata,
        {name: reopened.arrays["artifact_" + name] for name in artifacts},
        (
            reopened.arrays["names_payload"],
            reopened.arrays["names_offsets"],
            reopened.arrays["names_lengths"],
        ),
        discovery_complete=True,
    )
    graph = LineageGraph(
        LineageContext(
            captured.namespace,
            "graphviz-fixture-v1",
            "0",
            "COMPLETE_WITHIN_SCOPE",
            snapshot_id="a" * 32,
        ),
        reopened.arrays["artifact_artifact_id"],
        {name: reopened.arrays["edge_" + name] for name in graph_columns},
        evidence_ids=array("Q", (0, 1, 2)),
        transform_ids=array("Q", (0,)),
    )
    page = lineage_query(
        LineageIndex(graph),
        ArtifactSelector(artifact_id=1),
        depth=None,
        catalog=catalog,
    )
    completed = subprocess.run(
        [GRAPHVIZ, "-Tjson"],
        input=dot_result(page),
        encoding="utf-8",
        capture_output=True,
        check=True,
        timeout=30,
    )
    parsed = json.loads(completed.stdout)
    assert base64.b64decode(parsed["pipewhy_metadata_base64"], validate=True).decode(
        "utf-8"
    ) == json_result(page)
    nodes = {node["_gvid"]: node["name"] for node in parsed["objects"]}
    assert set(nodes.values()) == {
        "artifact_1",
        "artifact_2",
        "artifact_3",
        "artifact_4",
    }
    actual_edges = sorted(
        (int(edge["pipewhy_edge_id"]), nodes[edge["tail"]], nodes[edge["head"]])
        for edge in parsed["edges"]
    )
    expected = [
        (0, "artifact_1", "artifact_2"),
        (1, "artifact_2", "artifact_3"),
        (2, "artifact_2", "artifact_4"),
    ]
    if parallel_cycle:
        expected.extend(
            [
                (3, "artifact_1", "artifact_2"),
                (4, "artifact_2", "artifact_1"),
                (5, "artifact_1", "artifact_1"),
            ]
        )
    assert actual_edges == expected
    rendered = {
        node["name"]: "".join(
            operation["text"] for operation in node["_ldraw_"] if operation["op"] == "T"
        )
        for node in parsed["objects"]
    }
    assert rendered["artifact_1"] == 'A\\"\\\\N\\né'
    assert rendered["artifact_2"] == '""'
    assert rendered["artifact_4"] == "D\\\\G"
