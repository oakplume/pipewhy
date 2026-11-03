from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import platform
import sys
from typing import cast

import pytest

from pipewhy.adapters.contracts import UNKNOWN_LINEAGE_FAILURE
from pipewhy.adapters.xml import XmlAdapter, XmlSource
from pipewhy.formats import (
    XmlField,
    XmlName,
    XmlLimits,
    XmlReadError,
    XmlSchema,
    XmlWorkerLimits,
)
from pipewhy.model.labels import LabelDictionary
from pipewhy.model.tables import validate_columns
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def source(path):
    memory = 512 * 1024 * 1024 if sys.platform == "win32" else 1024 * 1024 * 1024
    return XmlSource(
        "orders",
        path,
        XmlSchema(
            XmlName("", "r"),
            XmlName("", "row"),
            (XmlField(0, XmlName("", "x"), "element", "text"),),
        ),
        XmlLimits(100000, 10000, 10000, 1000, 10, 3, 2, 1000, 100),
        XmlWorkerLimits(memory, 15000, 4000, 10000),
    )


def test_discovery_and_unknown_lineage_do_not_read_source(tmp_path):
    adapter = XmlAdapter(source(tmp_path / "missing"))
    assert adapter.source.kind == "xml"
    discovery = adapter.discover(batch_size=1)
    assert discovery.namespace == "pipewhy.xml.v1:orders"
    assert discovery.coverage == "COMPLETE"
    assert [batch["artifact_id"].tolist() for batch in discovery.batches] == [[0], [1]]
    labels = LabelDictionary.from_arrays(*discovery.labels)
    assert [labels.resolve(index) for index in (0, 1)] == ["xml:orders", "records"]
    for item in discovery.batches:
        validate_columns("artifacts", item)
    assert adapter.capabilities().scalar_types == ("text",)
    assert adapter.capabilities().consistency == "verified-local-sha256"
    lineage = adapter.lineage()
    assert lineage.coverage == "UNKNOWN" and lineage.failures == (
        UNKNOWN_LINEAGE_FAILURE,
    )
    assert lineage.evidence == lineage.transforms == b"[]"
    assert all(not column for column in lineage.edges.values())


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_real_verified_read_uses_bounded_batches(tmp_path):
    path = tmp_path / "data.xml"
    content = b"<r><row><x>a</x></row><row><x>b</x></row><row><x>c</x></row></r>"
    path.write_bytes(content)
    adapter = XmlAdapter(source(path))
    batches = list(adapter.read(1, sha256(content).hexdigest(), batch_size=100))
    views = [
        batch_views(batch.words, batch.offsets, batch.lengths) for batch in batches
    ]
    assert [len(offsets) for _, offsets, _ in views] == [2, 1]
    actual = [
        tuple(words[offset : offset + length])
        for words, offsets, lengths in views
        for offset, length in zip(offsets, lengths, strict=True)
    ]
    assert actual == [
        tuple(encode_record([(0, value)]).words) for value in ("a", "b", "c")
    ]
    with pytest.raises(XmlReadError, match="XML_SOURCE_VERSION_MISMATCH"):
        list(adapter.read(1, "0" * 64))


@pytest.mark.parametrize("scope", [2, -1, True, "0"])
def test_invalid_scope_is_rejected(tmp_path, scope):
    adapter = XmlAdapter(source(tmp_path / "missing"))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize(
    "artifact,version,batch_size",
    [(0, "0" * 64, 1), (1, "main", 1), (1, "0" * 64, False), (True, "0" * 64, 1)],
)
def test_invalid_read_request_fails_before_source_access(
    tmp_path, artifact, version, batch_size
):
    with pytest.raises(ValueError):
        XmlAdapter(source(tmp_path / "missing")).read(
            artifact, version, batch_size=batch_size
        )


@pytest.mark.parametrize("source_id", ["", "../bad", "é", "x" * 129])
def test_source_id_is_explicit(tmp_path, source_id):
    with pytest.raises(ValueError, match="source ID"):
        replace(source(tmp_path / "missing"), source_id=source_id)


@pytest.mark.parametrize("invalid", [None, {}, "source"])
def test_adapter_requires_explicit_source(invalid):
    with pytest.raises(ValueError, match="XmlSource"):
        XmlAdapter(invalid)


def test_source_requires_typed_path_schema_and_limits(tmp_path):
    original = source(tmp_path / "missing")
    with pytest.raises(ValueError, match="path"):
        replace(original, path=cast(Path, "missing"))
    with pytest.raises(ValueError, match="schema and limits"):
        replace(original, schema=cast(XmlSchema, None))
    with pytest.raises(ValueError, match="schema and limits"):
        replace(original, worker_limits=cast(XmlWorkerLimits, None))
