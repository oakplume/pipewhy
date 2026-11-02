from array import array
from collections.abc import Buffer
from hashlib import sha256
import json
from pathlib import Path

from pipewhy.fingerprint.records import FingerprintContext
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import (
    validate_columns,
    validate_payloads,
    validate_relationships,
)
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata


def test_shared_c1_model_survives_snapshot_publication_and_consumer_validation(
    tmp_path,
):
    fixture = json.loads(
        (Path(__file__).parents[1] / "fixtures" / "model_v1.json").read_text(
            encoding="utf-8"
        )
    )
    arrays: dict[str, Buffer] = {
        f"{table}_{name}": array(
            "B" if definition["dtype"] == "uint8" else "Q",
            map(int, definition["values"]),
        )
        for table, columns in fixture["tables"].items()
        for name, definition in columns.items()
    }
    arrays.update(
        {
            f"ref_{name}": array("Q", map(int, definition["values"]))
            for name, definition in fixture["references"].items()
        }
    )
    labels = LabelDictionary()
    for name in fixture["labels"]:
        labels.intern(name)
    arrays.update(
        dict(
            zip(
                ("labels_payload", "labels_offsets", "labels_lengths"),
                labels.export_arrays(),
                strict=True,
            )
        )
    )
    schema = {
        table: {name: definition["dtype"] for name, definition in columns.items()}
        for table, columns in fixture["tables"].items()
    }
    context = FingerprintContext(
        sha256(json.dumps(schema, sort_keys=True).encode("utf-8")).hexdigest()
    )
    metadata = SnapshotMetadata(
        "c" * 32,
        "pipewhy.fixture.model.v1",
        "model-v1",
        "immutable-fixture",
        "all five tables",
        1,
        2,
        context,
        "value",
        "COMPLETE",
        2,
        2,
    )
    store = LocalSnapshotStore(tmp_path)
    store.publish(metadata, arrays)
    reopened = store.open(metadata.snapshot_id)
    assert reopened.metadata == metadata
    for name, original in arrays.items():
        assert (
            reopened.arrays[name].tobytes() == memoryview(original).cast("B").tobytes()
        )
        assert reopened.arrays[name].readonly
    references = {
        name: reopened.arrays[f"ref_{name}"] for name in fixture["references"]
    }
    for table, definitions in fixture["tables"].items():
        columns = {name: reopened.arrays[f"{table}_{name}"] for name in definitions}
        validate_columns(table, columns)
        validate_relationships(table, columns, reference_ids=references)
        validate_payloads(table, columns)
    restored_labels = LabelDictionary.from_arrays(
        *(
            reopened.arrays[name]
            for name in ("labels_payload", "labels_offsets", "labels_lengths")
        )
    )
    assert [
        restored_labels.resolve(identifier)
        for identifier in reopened.arrays["artifacts_name_id"]
    ] == ["root", "child"]
    assert reopened.arrays["values_payload_words"].tobytes() == bytes(8) + b"\xff" * 8
