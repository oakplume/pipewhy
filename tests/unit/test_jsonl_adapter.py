from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.jsonl import JsonlAdapter, JsonlSource
from pipewhy.formats import JsonlField, JsonlLimits, JsonlReadError, JsonlSchema
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import validate_columns
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record


def source(path):
    return JsonlSource(
        "orders",
        path,
        JsonlSchema((JsonlField(0, "x", "text"),)),
        JsonlLimits(4096, 1024, 256, 8, 2, 1024, 100, 32, 100),
    )


def test_discovery_capabilities_and_lineage_require_no_source_io(tmp_path):
    adapter = JsonlAdapter(source(tmp_path / "absent.jsonl"))
    discovery = adapter.discover(batch_size=1)
    assert discovery.namespace == "pipewhy.jsonl.v1:orders"
    assert discovery.coverage == "COMPLETE"
    assert [batch["artifact_id"].tolist() for batch in discovery.batches] == [[0], [1]]
    assert [
        LabelDictionary.from_arrays(*discovery.labels).resolve(i) for i in (0, 1)
    ] == ["jsonl:orders", "records"]
    for batch in discovery.batches:
        validate_columns("artifacts", batch)
    capability = adapter.capabilities()
    assert capability.discovery == "configured-scope-only"
    assert capability.consistency == "verified-local-sha256"
    assert not capability.historical_reads and capability.scalar_types == ("text",)
    lineage = adapter.lineage()
    assert lineage.coverage == "UNKNOWN" and lineage.failures == (
        UNKNOWN_LINEAGE_FAILURE,
    )
    assert lineage.evidence == lineage.transforms == b"[]"
    assert all(not values for values in lineage.edges.values())
    assert adapter.discover(batch_size=2**128).batches[0]["artifact_id"].tolist() == [
        0,
        1,
    ]


def test_read_uses_digest_caps_batches_and_preserves_values(tmp_path):
    path = tmp_path / "source.jsonl"
    payload = b'{"x":"a"}\n{"x":"b"}\n{"x":"c"}\n'
    path.write_bytes(payload)
    adapter = JsonlAdapter(source(path))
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
    with pytest.raises(JsonlReadError, match="JSONL_SOURCE_VERSION_MISMATCH"):
        list(adapter.read(1, "0" * 64))


@pytest.mark.parametrize("scope", [2, -1, True, "0"])
def test_unknown_scopes_fail(tmp_path, scope):
    adapter = JsonlAdapter(source(tmp_path / "absent"))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize(
    "artifact,version,batch_size",
    [(0, "0" * 64, 1), (1, "main", 1), (1, "0" * 64, False), (True, "0" * 64, 1)],
)
def test_invalid_reads_fail_before_access(tmp_path, artifact, version, batch_size):
    with pytest.raises(ValueError):
        JsonlAdapter(source(tmp_path / "absent")).read(
            artifact, version, batch_size=batch_size
        )


@pytest.mark.parametrize("source_id", ["", "../bad", "é", "x" * 129])
def test_invalid_source_identity_fails(tmp_path, source_id):
    with pytest.raises(ValueError, match="source ID"):
        replace(source(tmp_path / "absent"), source_id=source_id)


def test_source_identity_is_path_independent_and_source_configuration_is_required(
    tmp_path,
):
    first = source(tmp_path / "first")
    assert first.namespace == replace(first, path=tmp_path / "second").namespace
    with pytest.raises(ValueError, match="path"):
        replace(first, path="no")
    with pytest.raises(ValueError, match="schema and limits"):
        replace(first, limits=None)


@pytest.mark.parametrize("invalid", [None, {}, "source"])
def test_adapter_requires_explicit_source(invalid):
    with pytest.raises(ValueError, match="JsonlSource"):
        JsonlAdapter(invalid)
