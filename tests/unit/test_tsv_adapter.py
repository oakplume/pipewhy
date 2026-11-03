from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.tsv import TsvAdapter, TsvSource
from pipewhy.formats import CsvField, CsvLimits, TsvReadError, TsvSchema
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import NULL_ID, validate_columns
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def source(path: Path, *, source_id: str = "orders") -> TsvSource:
    return TsvSource(
        source_id,
        path,
        TsvSchema((CsvField(0, "x", "text"),)),
        CsvLimits(4096, 1024, 256, 16, 2, 1024, 100),
    )


@pytest.mark.parametrize(
    "scope,batch_size,expected", [(0, 1, [[0], [1]]), (0, 10, [[0, 1]]), (1, 1, [[1]])]
)
def test_discovery_is_configured_and_independent_of_file_availability(
    tmp_path, scope, batch_size, expected
):
    adapter = TsvAdapter(source(tmp_path / "missing.tsv"))
    discovery = adapter.discover(scope, batch_size=batch_size)
    assert discovery.namespace == "pipewhy.tsv.v1:orders"
    assert discovery.coverage == "COMPLETE"
    assert [batch["artifact_id"].tolist() for batch in discovery.batches] == expected
    labels = LabelDictionary.from_arrays(*discovery.labels)
    assert [labels.resolve(i) for i in range(2)] == ["tsv:orders", "records"]
    for batch in discovery.batches:
        validate_columns("artifacts", batch)
        assert batch["parent_id"].tolist() == [
            NULL_ID if item == 0 else 0 for item in batch["artifact_id"]
        ]
        assert batch["kind_id"].tolist() == [
            int(item == 1) for item in batch["artifact_id"]
        ]
    discovery.batches[0]["artifact_id"][0] = 99
    assert adapter.discover().batches[0]["artifact_id"].tolist() == [0, 1]
    assert adapter.discover(batch_size=2**128).batches[0]["artifact_id"].tolist() == [
        0,
        1,
    ]


def test_logical_identity_does_not_depend_on_path(tmp_path):
    first = TsvAdapter(source(tmp_path / "one.tsv")).discover()
    second = TsvAdapter(source(tmp_path / "other.tsv")).discover()
    assert first == second
    assert (
        TsvAdapter(source(tmp_path / "one.tsv", source_id="other")).discover().namespace
        != first.namespace
    )


def test_capabilities_and_lineage_are_explicit(tmp_path):
    adapter = TsvAdapter(source(tmp_path / "missing.tsv"))
    capabilities = adapter.capabilities()
    assert capabilities.consistency == "verified-local-sha256"
    assert capabilities.historical_reads is False
    assert capabilities.scalar_types == ("text",)
    assert capabilities.discovery == "configured-scope-only"
    assert capabilities.lineage == "unknown"
    for scope in (0, 1):
        lineage = adapter.lineage(scope)
        assert lineage.coverage == "UNKNOWN"
        assert lineage.failures == (UNKNOWN_LINEAGE_FAILURE,)
        assert lineage.evidence == lineage.transforms == b"[]"
        validate_columns("edges", lineage.edges)
        assert all(not column for column in lineage.edges.values())


@pytest.mark.parametrize("scope", [2, True, -1, NULL_ID, "0"])
def test_invalid_scope_is_not_discovery_or_lineage_success(tmp_path, scope):
    adapter = TsvAdapter(source(tmp_path / "missing.tsv"))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize("batch_size", [0, False, -1])
def test_invalid_discovery_and_read_batch_limits_fail(tmp_path, batch_size):
    adapter = TsvAdapter(source(tmp_path / "missing.tsv"))
    with pytest.raises(ValueError):
        adapter.discover(batch_size=batch_size)
    with pytest.raises(ValueError):
        adapter.read(1, sha256(b"x\n").hexdigest(), batch_size=batch_size)


def test_real_read_uses_exact_version_and_configured_batch_bound(tmp_path):
    path = tmp_path / "input.tsv"
    payload = b"x\na\nb\nc\n"
    path.write_bytes(payload)
    adapter = TsvAdapter(source(path))
    version = sha256(payload).hexdigest()
    batches = list(adapter.read(1, version, batch_size=10))
    views = [
        batch_views(batch.words, batch.offsets, batch.lengths) for batch in batches
    ]
    assert [len(offsets) for _, offsets, _ in views] == [2, 1]
    records = [
        tuple(words[offset : offset + length])
        for words, offsets, lengths in views
        for offset, length in zip(offsets, lengths, strict=True)
    ]
    assert records == [
        tuple(encode_record([(0, value)]).words) for value in ("a", "b", "c")
    ]
    assert [
        len(batch_views(batch.words, batch.offsets, batch.lengths)[1])
        for batch in adapter.read(1, version, batch_size=1)
    ] == [
        1,
        1,
        1,
    ]


def test_profile_is_preserved_and_source_failures_are_not_empty_success(tmp_path):
    path = tmp_path / "input.tsv"
    payload = "x\ne\u0301\n".encode()
    path.write_bytes(payload)
    adapter = TsvAdapter(source(path))
    version = sha256(payload).hexdigest()
    strict = list(adapter.read(1, version))
    logical = list(adapter.read(1, version, profile=Profile.LOGICAL))
    assert strict[0].profile_id == Profile.STRICT.identity
    assert logical[0].profile_id == Profile.LOGICAL.identity
    assert strict[0].words != logical[0].words
    with pytest.raises(TsvReadError, match="TSV_SOURCE_VERSION_MISMATCH"):
        list(adapter.read(1, sha256(b"other").hexdigest()))
    path.unlink()
    with pytest.raises(TsvReadError, match="TSV_SOURCE_UNAVAILABLE"):
        list(adapter.read(1, version))


def test_changed_source_after_provisional_batch_fails(tmp_path):
    path = tmp_path / "input.tsv"
    payload = b"x\na\nb\n"
    path.write_bytes(payload)
    adapter = TsvAdapter(source(path))
    batches = adapter.read(1, sha256(payload).hexdigest(), batch_size=1)
    next(batches)
    path.write_bytes(b"x\na\nc\n")
    with pytest.raises(TsvReadError, match="TSV_SOURCE_CHANGED"):
        list(batches)


@pytest.mark.parametrize(
    "artifact,version",
    [(0, "a" * 64), (2, "a" * 64), (True, "a" * 64), (1, "main"), (1, "A" * 64)],
)
def test_read_rejects_wrong_artifacts_and_non_digest_versions(
    tmp_path, artifact, version
):
    with pytest.raises(ValueError):
        TsvAdapter(source(tmp_path / "missing.tsv")).read(artifact, version)


@pytest.mark.parametrize("source_id", ["", "/path", "space in id", "é", "x" * 129])
def test_source_identity_is_explicit_and_portable(tmp_path, source_id):
    with pytest.raises(ValueError, match="source ID"):
        source(tmp_path / "missing.tsv", source_id=source_id)


@pytest.mark.parametrize("invalid", [None, {}, "not-a-source"])
def test_adapter_rejects_unconfigured_sources(invalid):
    with pytest.raises(ValueError, match="TsvSource"):
        TsvAdapter(invalid)


def test_source_rejects_wrong_path_schema_and_limits(tmp_path):
    valid = source(tmp_path / "missing.tsv")
    with pytest.raises(ValueError, match="path"):
        replace(valid, path="not-a-path")
    with pytest.raises(ValueError, match="schema and limits"):
        replace(valid, schema=None)
    with pytest.raises(ValueError, match="schema and limits"):
        replace(valid, limits=None)
