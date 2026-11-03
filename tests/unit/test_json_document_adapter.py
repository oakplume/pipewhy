from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.json_document import JsonDocumentAdapter, JsonDocumentSource
from pipewhy.formats import (
    JsonDocumentLimits,
    JsonDocumentReadError,
    JsonDocumentSchema,
    JsonField,
)
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import validate_columns
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record


def source(path):
    return JsonDocumentSource(
        "orders",
        path,
        JsonDocumentSchema((JsonField(0, "x", "text"),), "array"),
        JsonDocumentLimits(4096, 4096, 256, 8, 2, 1024, 100, 32, 100),
    )


def test_discovery_and_unknown_lineage_do_not_open_source(tmp_path):
    adapter = JsonDocumentAdapter(source(tmp_path / "missing"))
    discovery = adapter.discover(batch_size=1)
    assert discovery.namespace == "pipewhy.json-document.v1:orders"
    assert discovery.coverage == "COMPLETE"
    assert [batch["artifact_id"].tolist() for batch in discovery.batches] == [[0], [1]]
    labels = LabelDictionary.from_arrays(*discovery.labels)
    assert [labels.resolve(i) for i in (0, 1)] == ["json-document:orders", "records"]
    for batch in discovery.batches:
        validate_columns("artifacts", batch)
    assert adapter.capabilities().discovery == "configured-scope-only"
    assert adapter.capabilities().scalar_types == ("text",)
    lineage = adapter.lineage()
    assert lineage.coverage == "UNKNOWN" and lineage.failures == (
        UNKNOWN_LINEAGE_FAILURE,
    )
    assert lineage.evidence == lineage.transforms == b"[]"
    assert all(not column for column in lineage.edges.values())
    assert adapter.discover(batch_size=2**128).batches[0]["artifact_id"].tolist() == [
        0,
        1,
    ]


def test_real_document_read_caps_batches_and_verifies_digest(tmp_path):
    path = tmp_path / "data.json"
    payload = b'[{"x":"a"},{"x":"b"},{"x":"c"}]'
    path.write_bytes(payload)
    adapter = JsonDocumentAdapter(source(path))
    batches = list(adapter.read(1, sha256(payload).hexdigest(), batch_size=100))
    views = [
        batch_views(batch.words, batch.offsets, batch.lengths) for batch in batches
    ]
    assert [len(offsets) for _, offsets, _ in views] == [2, 1]
    result = [
        tuple(words[offset : offset + length])
        for words, offsets, lengths in views
        for offset, length in zip(offsets, lengths, strict=True)
    ]
    assert result == [
        tuple(encode_record([(0, value)]).words) for value in ("a", "b", "c")
    ]
    with pytest.raises(JsonDocumentReadError, match="JSON_SOURCE_VERSION_MISMATCH"):
        list(adapter.read(1, "0" * 64))


@pytest.mark.parametrize("scope", [2, -1, True, "0"])
def test_invalid_scope_fails(tmp_path, scope):
    adapter = JsonDocumentAdapter(source(tmp_path / "missing"))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize(
    "artifact,version,batch_size",
    [(0, "0" * 64, 1), (1, "main", 1), (1, "0" * 64, False), (True, "0" * 64, 1)],
)
def test_invalid_read_requests_fail_before_source_access(
    tmp_path, artifact, version, batch_size
):
    with pytest.raises(ValueError):
        JsonDocumentAdapter(source(tmp_path / "missing")).read(
            artifact, version, batch_size=batch_size
        )


@pytest.mark.parametrize("source_id", ["", "../bad", "é", "x" * 129])
def test_invalid_source_identity_fails(tmp_path, source_id):
    with pytest.raises(ValueError, match="source ID"):
        replace(source(tmp_path / "missing"), source_id=source_id)


@pytest.mark.parametrize("invalid", [None, {}, "source"])
def test_adapter_requires_explicit_source(invalid):
    with pytest.raises(ValueError, match="JsonDocumentSource"):
        JsonDocumentAdapter(invalid)
