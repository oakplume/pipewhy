from array import array
from collections.abc import Buffer
from hashlib import sha256
from pathlib import Path

import pytest

from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.query import (
    ArtifactCatalog,
    ArtifactSelector,
    SelectionReason,
    SelectionStatus,
    snapshot_query,
)
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata


@pytest.mark.parametrize("scope", [0, 2])
@pytest.mark.parametrize("batch_size", [1, 100])
def test_captured_c1_names_and_scope_resolve_after_c5_reopening(
    tmp_path, scope, batch_size
):
    adapter = LocalFixtureAdapter(Path(__file__).parents[1] / "fixtures" / "local")
    discovery = adapter.discover(scope, batch_size=batch_size)
    columns = {
        name: array("B" if name == "kind_id" else "Q")
        for name in ("artifact_id", "parent_id", "kind_id", "name_id")
    }
    for batch in discovery.batches:
        for name, values in batch.items():
            columns[name].extend(values)
    metadata = SnapshotMetadata(
        "a" * 32,
        discovery.namespace,
        "baseline-v1",
        adapter.capabilities().consistency,
        str(scope),
        1,
        2,
        FingerprintContext(
            sha256(
                b"C4: field 0=uint64 row_id; field 1=int cents or decimal dollars"
            ).hexdigest()
        ),
        # Discovery-only capture requested no normalized data records.
        "dataset",
        "COMPLETE",
        0,
        0,
    )
    arrays: dict[str, Buffer] = {
        "artifacts_" + name: values for name, values in columns.items()
    }
    arrays.update(
        {
            name: values
            for name, values in zip(
                ("names_payload", "names_offsets", "names_lengths"),
                discovery.labels,
                strict=True,
            )
        }
    )
    arrays["discovery_complete"] = array("B", [int(discovery.coverage == "COMPLETE")])
    store = LocalSnapshotStore(tmp_path)
    store.publish(metadata, arrays)
    saved = store.open(metadata.snapshot_id)
    catalog = ArtifactCatalog(
        saved.metadata,
        {name: saved.arrays["artifacts_" + name] for name in columns},
        (
            saved.arrays["names_payload"],
            saved.arrays["names_offsets"],
            saved.arrays["names_lengths"],
        ),
        discovery_complete=bool(saved.arrays["discovery_complete"][0]),
    )
    first = snapshot_query(catalog, limit=2)
    assert first.returned_count <= 2 and first.metadata is saved.metadata
    assert first.total_count == (5 if scope == 0 else 1)
    assert first.columns["artifact_id"].tolist() == ([0, 1] if scope == 0 else [2])
    for name_id in first.columns["name_id"]:
        assert first.names.resolve(name_id) == catalog.resolve_name(name_id)
    if first.next_cursor is not None:
        reopened = store.open(metadata.snapshot_id)
        reloaded_catalog = ArtifactCatalog(
            reopened.metadata,
            {name: reopened.arrays["artifacts_" + name] for name in columns},
            (
                reopened.arrays["names_payload"],
                reopened.arrays["names_offsets"],
                reopened.arrays["names_lengths"],
            ),
            discovery_complete=bool(reopened.arrays["discovery_complete"][0]),
        )
        resumed = snapshot_query(reloaded_catalog, limit=2, cursor=first.next_cursor)
        assert resumed.columns["artifact_id"].tolist() == [2, 3]
        assert resumed.query_id == first.query_id
    for selector in (ArtifactSelector(artifact_id=2), ArtifactSelector(name="B")):
        result = catalog.resolve(selector)
        assert result.status is SelectionStatus.FOUND and result.artifact_id == 2
        assert result.metadata is saved.metadata and result.metadata.scope == str(scope)
    path = catalog.resolve(ArtifactSelector(path=("fixture", "B")))
    if scope == 0:
        assert path.status is SelectionStatus.FOUND and path.artifact_id == 2
        assert catalog.sorted_ids.tolist() == [0, 1, 2, 3, 4]
    else:
        assert path.status is SelectionStatus.UNAVAILABLE
        assert path.reason is SelectionReason.PATH_ANCESTRY_UNAVAILABLE
        assert (
            catalog.resolve(ArtifactSelector(name="A")).status
            is SelectionStatus.NOT_FOUND_WITHIN_SCOPE
        )
        assert catalog.sorted_ids.tolist() == [2]
