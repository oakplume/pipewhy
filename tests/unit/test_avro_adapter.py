from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import platform
import sys
from typing import cast

import pytest

from pipewhy.adapters.avro import AvroAdapter, AvroSource
from pipewhy.formats import AvroReadError, AvroSchema, AvroWorkerLimits
from pipewhy.normalize.batches import batch_views
from tests.unit.test_avro_container import limits, make_file, schema

SUPPORTED = sys.platform == "win32" or (
    sys.platform == "linux" and platform.machine() == "x86_64"
)


def source(path):
    return AvroSource(
        "orders",
        path,
        schema(),
        limits(),
        AvroWorkerLimits(512 * 1024 * 1024, 15000, 4000, 10000),
    )


@pytest.mark.skipif(not SUPPORTED, reason="Qualified local worker platforms")
def test_real_reader_honors_batch_size_and_source_version(tmp_path):
    content = make_file(tmp_path)
    adapter = AvroAdapter(source(tmp_path / "rows.avro"))
    batches = list(adapter.read(1, sha256(content).hexdigest(), batch_size=1))
    assert [len(batch_views(b.words, b.offsets, b.lengths)[1]) for b in batches] == [
        1,
        1,
    ]
    with pytest.raises(AvroReadError, match="AVRO_SOURCE_VERSION_MISMATCH"):
        list(adapter.read(1, "0" * 64))


@pytest.mark.parametrize("scope", [2, -1, True, "0"])
def test_invalid_scope_is_rejected(tmp_path, scope):
    adapter = AvroAdapter(source(tmp_path / "missing"))
    with pytest.raises(ValueError):
        adapter.discover(scope)
    with pytest.raises(ValueError):
        adapter.lineage(scope)


@pytest.mark.parametrize(
    "artifact,version,batch_size",
    [(0, "0" * 64, 1), (1, "main", 1), (1, "0" * 64, False), (True, "0" * 64, 1)],
)
def test_invalid_reads_fail_before_source_access(
    tmp_path, artifact, version, batch_size
):
    with pytest.raises(ValueError):
        AvroAdapter(source(tmp_path / "missing")).read(
            artifact, version, batch_size=batch_size
        )


@pytest.mark.parametrize("source_id", ["", "../bad", "é", "x" * 129])
def test_source_identity_is_explicit(tmp_path, source_id):
    with pytest.raises(ValueError, match="source ID"):
        replace(source(tmp_path / "missing"), source_id=source_id)


@pytest.mark.parametrize("invalid", [None, {}, "source"])
def test_adapter_requires_explicit_source(invalid):
    with pytest.raises(ValueError, match="AvroSource"):
        AvroAdapter(invalid)


def test_source_requires_typed_path_schema_and_limits(tmp_path):
    original = source(tmp_path / "missing")
    with pytest.raises(ValueError, match="path"):
        replace(original, path=cast(Path, "missing"))
    with pytest.raises(ValueError, match="schema and limits"):
        replace(original, schema=cast(AvroSchema, None))
    with pytest.raises(ValueError, match="schema and limits"):
        replace(original, worker_limits=cast(AvroWorkerLimits, None))
