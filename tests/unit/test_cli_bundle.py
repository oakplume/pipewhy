from array import array
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import shutil

import pytest

from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_fixture
from pipewhy.cli.config import SourceConfiguration
from pipewhy.compare import compare, Status
from pipewhy.lineage import check_copy, check_transform, CheckStatus, EvidenceKind
from pipewhy.lineage.retained import check_retained_records
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.query import ArtifactSelector, snapshot_query, lineage_query
from pipewhy.snapshots import LocalSnapshotStore
from pipewhy.snapshots.manifest import canonical_json

FIXTURES = Path(__file__).parents[1] / "fixtures" / "local"


@pytest.fixture
def saved(tmp_path):
    return scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        LocalSnapshotStore(tmp_path / "store"),
        "baseline-v1",
        retain="value",
    )


def changed(snapshot, **arrays):
    return snapshot._replace(
        arrays={
            **snapshot.arrays,
            **{name: memoryview(value) for name, value in arrays.items()},
        }
    )


def edited_control(snapshot, role, **fields):
    document = json.loads(bytes(snapshot.arrays[role]))
    document.update(fields)
    return changed(snapshot, **{role: canonical_json(document)})


def test_offline_reopening_preserves_inventory_checks_and_actual_retained_values(
    tmp_path, monkeypatch
):
    from pipewhy.adapters.local import LocalFixtureAdapter

    source_path = tmp_path / "source"
    shutil.copytree(FIXTURES, source_path)
    source = SourceConfiguration("local-fixture", source_path)
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_fixture(source, store, "baseline-v1", retain="value")
    source_path.rename(tmp_path / "offline")

    def forbidden_source(*args, **kwargs):
        raise AssertionError("source reopened during saved query")

    monkeypatch.setattr(LocalFixtureAdapter, "__init__", forbidden_source)
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    page = snapshot_query(bundle.catalog)
    assert page.columns["artifact_id"].tolist() == [0, 1, 2, 3, 4]
    assert [page.names.resolve(index) for index in range(5)] == [
        "fixture",
        "A",
        "B",
        "C",
        "D",
    ]
    graph = bundle.index.graph
    assert graph.context.source_version.startswith("sha256:")
    assert graph.context.source_version != snapshot.metadata.source_version
    assert graph.context.snapshot_id == snapshot.metadata.snapshot_id
    assert all(
        entry.kind is EvidenceKind.DECLARED and not entry.timing_known
        for entry in bundle.evidence
    )
    assert (
        check_copy(graph, bundle.observations, 0, evidence=bundle.evidence[0]).status
        is CheckStatus.PASS
    )
    check = check_transform(
        graph,
        bundle.observations,
        1,
        rule=bundle.transforms[0],
        source=bundle.retained(2),
        target=bundle.retained(3),
        evidence=bundle.evidence[1],
    )
    assert check.check.status is CheckStatus.PASS
    for artifact in range(1, 5):
        retained = bundle.retained(artifact)
        assert retained is not None and retained.observation_id == 100 + artifact
        assert (
            check_retained_records(retained, bundle.observations, artifact).status
            is CheckStatus.PASS
        )
    assert bundle.retained(0) is None and bundle.retained(99) is None
    edges = lineage_query(
        bundle.index,
        ArtifactSelector(artifact_id=1),
        catalog=bundle.catalog,
        evidence=bundle.evidence,
        depth=None,
    )
    assert edges.columns["edge_id"].tolist() == [0, 1, 2]
    with pytest.raises(ValueError, match="Retained artifact"):
        bundle.retained(NULL_ID)


@pytest.mark.parametrize("retain", ["dataset", "value"])
def test_declaration_identity_is_independent_of_data_version_profile_backend_and_retention(
    tmp_path, retain
):
    store = LocalSnapshotStore(tmp_path)
    source = SourceConfiguration("local-fixture", FIXTURES)
    before = load_capture(scan_fixture(source, store, "baseline-v1"))
    after = load_capture(
        scan_fixture(
            source,
            store,
            "mutation-v1",
            retain=retain,
            profile=Profile.LOGICAL,
            backend="cpu",
        )
    )
    assert (
        before.index.graph.context.source_version
        == after.index.graph.context.source_version
    )
    assert (
        before.index.graph.context.snapshot_id != after.index.graph.context.snapshot_id
    )
    assert before.backend == "reference" and after.backend == "cpu"
    assert before.retained(2) is None
    assert (after.retained(2) is None) is (retain == "dataset")
    assert (
        compare(before.observations, after.observations).overall is Status.INCOMPARABLE
    )
    declaration = json.loads(bytes(after.snapshot.arrays["declarations"]))
    declaration["evidence"][0]["description"] += " revised"
    revised = load_capture(
        changed(after.snapshot, declarations=canonical_json(declaration))
    )
    assert (
        revised.index.graph.context.source_version
        != after.index.graph.context.source_version
    )


def test_historical_profile_descriptor_is_preserved_without_current_alias_rebinding(
    saved,
):
    descriptor = "pipewhy.normalization\0wire=1\0profile=logical-v1\0unicode=historic"
    context = replace(
        saved.metadata.context,
        profile_id=sha256(descriptor.encode("ascii")).hexdigest(),
    )
    historical = edited_control(
        saved._replace(metadata=replace(saved.metadata, context=context)),
        "capture_metadata",
        normalization_descriptor=descriptor,
    )
    bundle = load_capture(historical)
    assert bundle.normalization_descriptor == descriptor
    assert bundle.observations.context.fingerprint.profile_id == context.profile_id
    assert (
        compare(bundle.observations, bundle.observations).overall is Status.INCOMPARABLE
    )


@pytest.mark.parametrize("scope", [0, 3])
def test_missing_read_survives_reopen_and_never_gets_retained_records(tmp_path, scope):
    snapshot = scan_fixture(
        SourceConfiguration("local-fixture", FIXTURES),
        LocalSnapshotStore(tmp_path),
        "missing-v1",
        scope=scope,
        retain="value",
    )
    bundle = load_capture(snapshot)
    assert bundle.retained(3) is None
    assert bundle.observations.context.capture_failures == ("3:INJECTED_READ_FAILURE",)
    assert bundle.index.graph.context.coverage == "COMPLETE_WITHIN_SCOPE"
    if scope:
        assert bundle.catalog.columns["parent_id"].tolist() == [0]
        assert bundle.index.graph.edge_count == 0


@pytest.mark.parametrize(
    "fields",
    [
        {"format": "other"},
        {"version": True},
        {"version": 2},
        {"backend": "auto"},
        {"observation_resolution": "value"},
        {"lineage_coverage": "UNKNOWN"},
        {"extra": 1},
        {"normalization_descriptor": 1},
        {"normalization_descriptor": "different"},
    ],
)
def test_invalid_version_policy_or_profile_is_rejected(saved, fields):
    with pytest.raises(ValueError):
        load_capture(edited_control(saved, "capture_metadata", **fields))


def test_unknown_array_inventory_and_control_dtypes_are_not_guessed(saved):
    arrays = dict(saved.arrays)
    del arrays["capture_metadata"]
    with pytest.raises(ValueError, match="array inventory"):
        load_capture(saved._replace(arrays=arrays))
    with pytest.raises(ValueError, match="array inventory"):
        load_capture(changed(saved, extra=array("Q")))
    with pytest.raises(TypeError, match="UTF8 bytes"):
        load_capture(changed(saved, capture_metadata=array("Q", [1])))
    with pytest.raises(ValueError, match="Duplicate manifest key"):
        load_capture(
            changed(
                saved, declarations=b'{"evidence":[],"evidence":[],"transforms":[]}'
            )
        )


@pytest.mark.parametrize(
    "value", [array("B"), array("B", [1, 1]), array("B", [2]), array("Q", [1])]
)
def test_discovery_boolean_shape_and_dtype_are_validated(saved, value):
    with pytest.raises(ValueError, match="boolean byte"):
        load_capture(changed(saved, discovery_complete=value))


def test_unsupported_record_schema_is_explicit(saved):
    metadata = replace(
        saved.metadata, context=replace(saved.metadata.context, schema_id="f" * 64)
    )
    with pytest.raises(ValueError, match="record schema"):
        load_capture(saved._replace(metadata=metadata))


@pytest.mark.parametrize(
    "field,value",
    [
        ("c1_artifact_id", [0, 1, 2, 3, 8]),
        ("c1_parent_id", [NULL_ID, 0, 0, 0, 1]),
        ("c1_kind_id", [0, 1, 1, 1, 0]),
    ],
)
def test_catalog_and_observation_identity_must_agree(saved, field, value):
    with pytest.raises(ValueError, match="identities disagree"):
        load_capture(
            changed(
                saved,
                **{field: array("B" if field.endswith("kind_id") else "Q", value)},
            )
        )


def test_capture_timestamps_counts_fingerprint_packing_and_failure_metadata_bind(saved):
    with pytest.raises(ValueError, match="outside capture interval"):
        load_capture(
            saved._replace(
                metadata=replace(saved.metadata, started_at_ns=0, finished_at_ns=1)
            )
        )
    with pytest.raises(ValueError, match="fingerprint counts"):
        load_capture(
            saved._replace(
                metadata=replace(saved.metadata, returned_records=9, expected_records=9)
            )
        )
    with pytest.raises(ValueError, match="unreferenced words"):
        load_capture(
            changed(
                saved,
                c6_fingerprint_words=array(
                    "Q", [*saved.arrays["c6_fingerprint_words"], 1]
                ),
            )
        )
    offsets = array("Q", saved.arrays["c6_fingerprint_offset"])
    offsets[0] = 1
    with pytest.raises(ValueError, match="must be packed"):
        load_capture(changed(saved, c6_fingerprint_offset=offsets))
    with pytest.raises(ValueError, match="failed reads disagree"):
        load_capture(
            saved._replace(
                metadata=replace(
                    saved.metadata, coverage="PARTIAL", failures=("unexpected",)
                )
            )
        )
    read_complete = array("B", saved.arrays["c6_read_complete"])
    read_complete[1] = 0
    with pytest.raises(ValueError, match="complete or failed"):
        load_capture(changed(saved, c6_read_complete=read_complete))


@pytest.mark.parametrize(
    "mutation,message",
    [
        ("dataset", "unadvertised"),
        ("record", "resolution"),
        ("owners", "counts"),
        ("packed", "packed"),
        ("sorted", "owner-sorted"),
        ("trailing", "unreferenced"),
        ("unknown_owner", "complete observation"),
        ("wrong_counts", "differs from its fingerprint"),
    ],
)
def test_retained_record_role_validation(saved, mutation, message):
    if mutation in ("dataset", "record"):
        snapshot = saved._replace(metadata=replace(saved.metadata, resolution=mutation))
    elif mutation == "owners":
        snapshot = changed(saved, record_artifact_id=array("Q", [1]))
    elif mutation == "packed":
        offsets = array("Q", saved.arrays["record_offsets"])
        offsets[0] = offsets[1]
        snapshot = changed(saved, record_offsets=offsets)
    elif mutation == "sorted":
        snapshot = changed(
            saved, record_artifact_id=array("Q", [2, 1, 2, 2, 3, 3, 4, 4])
        )
    elif mutation == "trailing":
        snapshot = changed(
            saved, record_words=array("Q", [*saved.arrays["record_words"], 1])
        )
    elif mutation == "unknown_owner":
        snapshot = changed(
            saved, record_artifact_id=array("Q", [1, 1, 2, 2, 3, 3, 9, 9])
        )
    else:
        snapshot = changed(
            saved, record_artifact_id=array("Q", [1, 1, 1, 2, 3, 3, 4, 4])
        )
    with pytest.raises(ValueError, match=message):
        load_capture(snapshot)


@pytest.mark.parametrize(
    "fields,message",
    [
        ({"evidence": {}}, "lists"),
        ({"transforms": {}}, "lists"),
        (
            {"evidence": [{"evidence_id": 0, "kind": "observed", "description": "x"}]},
            "evidence kind",
        ),
        (
            {
                "evidence": [
                    {"evidence_id": 0, "kind": "declared-copy", "description": ""}
                ]
            },
            "description",
        ),
        ({"evidence": []}, "reference"),
        ({"transforms": []}, "reference"),
        ({"extra": []}, "field set"),
    ],
)
def test_declaration_shapes_kinds_and_edge_references_are_validated(
    saved, fields, message
):
    with pytest.raises(ValueError, match=message):
        load_capture(edited_control(saved, "declarations", **fields))


def test_transform_invariant_and_duplicate_declaration_ids_are_validated(saved):
    declarations = json.loads(bytes(saved.arrays["declarations"]))
    declarations["transforms"][0]["invariant"] = ""
    with pytest.raises(ValueError, match="invariant"):
        load_capture(changed(saved, declarations=canonical_json(declarations)))
    declarations = json.loads(bytes(saved.arrays["declarations"]))
    declarations["evidence"].append(declarations["evidence"][0])
    with pytest.raises(ValueError, match="unique"):
        load_capture(changed(saved, declarations=canonical_json(declarations)))
