from dataclasses import replace

import pytest

from pipewhy.adapters.enron import EnronAdapter
from pipewhy.adapters.enron.source import NAMESPACE, LINEAGE_FAILURE
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, validate_columns
from tests.helpers.enron import ROW, source_fixture


def test_capabilities_state_actual_type_history_and_lineage_support(tmp_path):
    source = source_fixture(tmp_path, [ROW])
    capabilities = EnronAdapter(source).capabilities()
    assert capabilities.consistency == "verified-immutable-git-revision"
    assert capabilities.historical_reads is True
    assert capabilities.scalar_types == (
        "nullable-string",
        "nullable-timestamp-us-UTC",
        "nullable-recipient-list-json-v1",
    )
    assert capabilities.lineage == "unknown"
    assert capabilities.failure_injection is False


@pytest.mark.parametrize(
    "scope,batch_size,expected_ids",
    [(0, 1, [[0], [1]]), (0, 20, [[0, 1]]), (1, 1, [[1]])],
)
def test_discovery_uses_stable_logical_artifacts(
    tmp_path, scope, batch_size, expected_ids
):
    adapter = EnronAdapter(source_fixture(tmp_path, [ROW]))
    discovery = adapter.discover(scope, batch_size=batch_size)
    assert discovery.namespace == NAMESPACE
    assert discovery.coverage == "COMPLETE"
    assert [
        batch["artifact_id"].tolist() for batch in discovery.batches
    ] == expected_ids
    labels = LabelDictionary.from_arrays(*discovery.labels)
    assert [labels.resolve(index) for index in range(2)] == [
        "corbt/enron-emails",
        "train",
    ]
    for batch in discovery.batches:
        validate_columns("artifacts", batch)
        assert batch["parent_id"].tolist() == [
            NULL_ID if identifier == 0 else 0 for identifier in batch["artifact_id"]
        ]
        assert batch["kind_id"].tolist() == [
            int(identifier == 1) for identifier in batch["artifact_id"]
        ]
    discovery.batches[0]["artifact_id"][0] = 99
    assert adapter.discover().batches[0]["artifact_id"].tolist() == [0, 1]


def test_cache_directory_and_revision_do_not_change_artifact_identity(tmp_path):
    source = source_fixture(tmp_path, [ROW])
    first = EnronAdapter(source).discover()
    second = EnronAdapter(
        replace(
            source,
            directory=tmp_path / "moved",
            manifest=replace(source.manifest, revision="b" * 40),
        )
    ).discover()
    assert first == second


@pytest.mark.parametrize("scope", [2, True, -1, NULL_ID, "0"])
def test_unsupported_scope_fails(tmp_path, scope):
    adapter = EnronAdapter(source_fixture(tmp_path, [ROW]))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize("batch_size", [0, False, -1])
def test_discovery_requires_positive_batch_size(tmp_path, batch_size):
    with pytest.raises(ValueError):
        EnronAdapter(source_fixture(tmp_path, [ROW])).discover(batch_size=batch_size)


def test_lineage_is_unknown_with_explicit_reason_and_no_edges(tmp_path):
    adapter = EnronAdapter(source_fixture(tmp_path, [ROW]))
    for scope in (0, 1):
        lineage = adapter.lineage(scope)
        assert lineage.coverage == "UNKNOWN"
        assert lineage.failures == (LINEAGE_FAILURE,)
        assert lineage.evidence == lineage.transforms == b"[]"
        validate_columns("edges", lineage.edges)
        assert all(len(column) == 0 for column in lineage.edges.values())


def test_read_requires_the_prepared_version_and_dataset(tmp_path):
    source = source_fixture(tmp_path, [ROW])
    adapter = EnronAdapter(source)
    assert len(list(adapter.read(1, source.manifest.revision))) == 1
    for artifact, version in [
        (0, source.manifest.revision),
        (2, source.manifest.revision),
        (True, source.manifest.revision),
        (1, "b" * 40),
        (1, "main"),
    ]:
        with pytest.raises(ValueError):
            list(adapter.read(artifact, version))


@pytest.mark.parametrize("source", [None, {}, "unprepared-cache"])
def test_adapter_requires_prepared_source(source):
    with pytest.raises(ValueError, match="prepared pinned"):
        EnronAdapter(source)
