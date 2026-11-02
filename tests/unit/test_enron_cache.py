from dataclasses import replace
from email.message import Message
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
from urllib.error import HTTPError

import pytest

from pipewhy.adapters.enron import (
    EnronConfiguration,
    PinnedSource,
    SourceFile,
    SourceManifest,
    prepare_source,
)
from pipewhy.adapters.enron import cache

REVISION = "c" * 40
PAYLOAD = b"synthetic parquet bytes"
FILE = SourceFile(
    "data/train-00000-of-00001.parquet", len(PAYLOAD), sha256(PAYLOAD).hexdigest()
)
MANIFEST = SourceManifest(REVISION, 3, (FILE,))


class Response(BytesIO):
    def __init__(self, payload, headers=None):
        super().__init__(payload)
        self.headers = headers or {}


def upstream(monkeypatch, *, body=PAYLOAD, metadata=None, tree=None, headers=None):
    calls = []
    if metadata is None:
        metadata = {
            "id": cache.REPOSITORY,
            "sha": REVISION,
            "cardData": {
                "configs": [
                    {
                        "config_name": "default",
                        "data_files": [{"split": "train", "path": "data/train-*"}],
                    }
                ],
                "dataset_info": {
                    "splits": [{"name": "train", "num_examples": 3}],
                },
            },
        }
    if tree is None:
        tree = [
            {
                "type": "file",
                "path": FILE.path,
                "size": FILE.size,
                "lfs": {"size": FILE.size, "oid": FILE.sha256},
            }
        ]

    def open_url(url, *, timeout):
        calls.append(url)
        assert timeout == 60
        if "/revision/" in url:
            return Response(json.dumps(metadata).encode(), headers)
        if "/tree/" in url:
            return Response(json.dumps(tree).encode(), headers)
        assert f"/resolve/{REVISION}/{FILE.path}?download=true" in url
        return Response(body)

    monkeypatch.setattr(cache, "urlopen", open_url)
    return calls


def cached(tmp_path, manifest=MANIFEST, payload=PAYLOAD):
    directory = tmp_path / manifest.revision
    directory.mkdir()
    (directory / "manifest.json").write_bytes(manifest.to_bytes())
    (directory / Path(FILE.path).name).write_bytes(payload)
    return directory


def test_download_then_offline_reuse(monkeypatch, tmp_path):
    calls = upstream(monkeypatch)
    configuration = EnronConfiguration(tmp_path, REVISION)
    assert not calls
    source = prepare_source(configuration)
    assert source == PinnedSource(tmp_path / REVISION, MANIFEST)
    assert source.paths[0].read_bytes() == PAYLOAD
    assert len(calls) == 3
    assert all(REVISION in url for url in calls)
    assert not list(source.directory.glob("*.partial"))

    def forbidden(*args, **kwargs):
        pytest.fail("Verified cache preparation must not request a URL")

    monkeypatch.setattr(cache, "urlopen", forbidden)
    assert prepare_source(replace(configuration, offline=True)) == source
    assert prepare_source(configuration) == source


@pytest.mark.parametrize(
    "revision", ["main", "latest", "a" * 39, "F" * 40, "../escape", None]
)
def test_explicit_revision_required(revision, tmp_path):
    with pytest.raises(ValueError, match="40-character"):
        EnronConfiguration(tmp_path, revision)


@pytest.mark.parametrize(
    "changes",
    [{"cache": "cache"}, {"offline": 1}, {"source_limit": 0}, {"metadata_limit": True}],
)
def test_configuration_rejects_invalid_limits(changes, tmp_path):
    with pytest.raises(ValueError):
        replace(EnronConfiguration(tmp_path, REVISION), **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"path": "../train.parquet"},
        {"path": "data/train-00000-of-00001.parquet/other"},
        {"path": None},
        {"size": True},
        {"size": 0},
        {"sha256": "a" * 63},
        {"sha256": None},
    ],
)
def test_file_identity_is_strict(changes):
    with pytest.raises(ValueError):
        replace(FILE, **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"files": []},
        {"files": ()},
        {"files": (object(),)},
        {"files": (FILE, FILE)},
        {"expected_records": False},
        {"files": (replace(FILE, path="data/train-00001-of-00002.parquet"),)},
    ],
)
def test_manifest_requires_complete_ordered_shards(changes):
    with pytest.raises(ValueError):
        replace(MANIFEST, **changes)


@pytest.mark.parametrize(
    "changes",
    [
        {"version": True},
        {"format": "other"},
        {"repository": "other/enron"},
        {"extra": 1},
        {"files": {}},
        {"files": [{"path": FILE.path}]},
    ],
)
def test_manifest_field_validation(changes):
    document = json.loads(MANIFEST.to_bytes())
    document.update(changes)
    with pytest.raises(ValueError):
        SourceManifest.from_bytes(json.dumps(document).encode())


def test_manifest_rejects_duplicate_json_keys():
    with pytest.raises(ValueError, match="Duplicate"):
        SourceManifest.from_bytes(b'{"version":1,"version":1}')
    assert SourceManifest.from_bytes(MANIFEST.to_bytes()) == MANIFEST


def test_offline_missing_cache_never_connects(monkeypatch, tmp_path):
    calls = upstream(monkeypatch)
    with pytest.raises(FileNotFoundError, match="offline"):
        prepare_source(EnronConfiguration(tmp_path, REVISION, offline=True))
    assert not calls
    directory = cached(tmp_path)
    (directory / Path(FILE.path).name).unlink()
    with pytest.raises(FileNotFoundError, match="shard"):
        prepare_source(EnronConfiguration(tmp_path, REVISION, offline=True))
    assert not calls


@pytest.mark.parametrize("payload", [b"", b"x" * len(PAYLOAD), PAYLOAD + b"x"])
def test_corrupt_existing_file_is_not_repaired(monkeypatch, tmp_path, payload):
    directory = cached(tmp_path, payload=payload)
    calls = upstream(monkeypatch)
    with pytest.raises(ValueError, match="mismatch"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))
    assert not calls
    assert (directory / Path(FILE.path).name).read_bytes() == payload


@pytest.mark.parametrize("payload", [PAYLOAD[:-1], b"x" * len(PAYLOAD), PAYLOAD + b"x"])
def test_failed_download_publishes_no_file_or_manifest(monkeypatch, tmp_path, payload):
    upstream(monkeypatch, body=payload)
    with pytest.raises(ValueError, match="mismatch|exceeds"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))
    assert list((tmp_path / REVISION).iterdir()) == []


def test_limits_apply_before_download(monkeypatch, tmp_path):
    calls = upstream(monkeypatch)
    with pytest.raises(ValueError, match="compressed source limit"):
        prepare_source(
            EnronConfiguration(tmp_path, REVISION, source_limit=FILE.size - 1)
        )
    assert len(calls) == 2
    with pytest.raises(ValueError, match="response limit"):
        prepare_source(EnronConfiguration(tmp_path, REVISION, metadata_limit=5))
    directory = cached(tmp_path)
    with pytest.raises(ValueError, match="Cached Enron metadata"):
        prepare_source(EnronConfiguration(tmp_path, REVISION, metadata_limit=5))
    document = json.loads((directory / "manifest.json").read_bytes())
    document["revision"] = "a" * 40
    (directory / "manifest.json").write_text(json.dumps(document))
    with pytest.raises(ValueError, match="different revision"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


@pytest.mark.parametrize(
    "metadata",
    [
        [],
        {"sha": "a" * 40, "id": cache.REPOSITORY},
        {"sha": REVISION, "id": cache.REPOSITORY},
        {
            "sha": REVISION,
            "id": cache.REPOSITORY,
            "cardData": {"dataset_info": {"config_name": "other", "splits": []}},
        },
        {
            "sha": REVISION,
            "id": cache.REPOSITORY,
            "cardData": {
                "dataset_info": {"config_name": "default", "splits": [{"name": "test"}]}
            },
        },
    ],
)
def test_unsupported_upstream_metadata_fails(monkeypatch, tmp_path, metadata):
    upstream(monkeypatch, metadata=metadata)
    with pytest.raises(ValueError, match="metadata|configuration|split|revision"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


@pytest.mark.parametrize(
    "tree",
    [
        {},
        [],
        [{}],
        [{"type": "directory"}],
        [{"type": "file", "size": 1, "lfs": {"size": 2}}],
    ],
)
def test_unsupported_tree_is_not_partial_success(monkeypatch, tmp_path, tree):
    upstream(monkeypatch, tree=tree)
    with pytest.raises(ValueError):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


def test_metadata_pagination_is_explicitly_rejected(monkeypatch, tmp_path):
    upstream(monkeypatch, headers={"Link": '<next>; rel="next"'})
    with pytest.raises(ValueError, match="Paginated"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


def test_network_failure_keeps_cause_without_url_in_message(monkeypatch, tmp_path):
    failure = HTTPError(
        "https://private-cdn/?token=secret", 403, "denied", Message(), None
    )

    def fail(*args, **kwargs):
        raise failure

    monkeypatch.setattr(cache, "urlopen", fail)
    with pytest.raises(OSError, match="revision access") as caught:
        prepare_source(EnronConfiguration(tmp_path, REVISION))
    assert "secret" not in str(caught.value)
    assert caught.value.__cause__ is failure


def test_publish_race_accepts_only_same_content(monkeypatch, tmp_path):
    upstream(monkeypatch)
    publish = cache._publish

    def competing_writer(temporary, target):
        target.write_bytes(temporary.read_bytes())
        publish(temporary, target)

    monkeypatch.setattr(cache, "_publish", competing_writer)
    assert prepare_source(EnronConfiguration(tmp_path, REVISION)).manifest == MANIFEST
    assert not list((tmp_path / REVISION).glob("*.partial"))


@pytest.mark.parametrize("target_name", [Path(FILE.path).name, "manifest.json"])
def test_conflicting_publish_race_is_not_overwritten(
    monkeypatch, tmp_path, target_name
):
    upstream(monkeypatch)
    publish = cache._publish

    def conflicting_writer(temporary, target):
        if target.name == target_name:
            target.write_bytes(b"conflicting identity")
        publish(temporary, target)

    monkeypatch.setattr(cache, "_publish", conflicting_writer)
    with pytest.raises(ValueError, match="mismatch|Conflicting"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))
    assert (tmp_path / REVISION / target_name).read_bytes() == b"conflicting identity"
    assert not list((tmp_path / REVISION).glob("*.partial"))


def test_directory_instead_of_cached_file_fails(tmp_path):
    directory = tmp_path / REVISION
    (directory / "manifest.json").mkdir(parents=True)
    with pytest.raises(ValueError, match="regular files"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


def test_disk_failure_preserves_error_and_cleans_temporary(monkeypatch, tmp_path):
    upstream(monkeypatch)

    def fail_sync(descriptor):
        raise OSError("disk failure")

    monkeypatch.setattr(cache.os, "fsync", fail_sync)
    with pytest.raises(OSError, match="disk failure"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))
    assert list((tmp_path / REVISION).iterdir()) == []


def test_verified_offline_cache_needs_no_writes(monkeypatch, tmp_path):
    cached(tmp_path)

    def forbidden(*args, **kwargs):
        pytest.fail("Verified offline cache reuse must not create temporary files")

    monkeypatch.setattr(cache.tempfile, "mkstemp", forbidden)
    assert (
        prepare_source(EnronConfiguration(tmp_path, REVISION, offline=True)).manifest
        == MANIFEST
    )


def test_manifest_output_also_obeys_metadata_limit(monkeypatch, tmp_path):
    monkeypatch.setattr(cache, "_fetch_manifest", lambda configuration: MANIFEST)
    with pytest.raises(ValueError, match="source manifest exceeds"):
        prepare_source(EnronConfiguration(tmp_path, REVISION, metadata_limit=1))
    assert not (tmp_path / REVISION).exists()


def test_revision_symlink_is_rejected(monkeypatch, tmp_path):
    monkeypatch.setattr(Path, "is_symlink", lambda path: path == tmp_path / REVISION)
    with pytest.raises(ValueError, match="must not be a symlink"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))


def test_verified_handle_detects_metadata_change_even_if_bytes_match(tmp_path):
    directory = cached(tmp_path)
    path = directory / Path(FILE.path).name
    original = path.stat()
    with pytest.raises(ValueError, match="changed while reading"):
        with cache.verified_file(path, FILE) as source:
            assert source.read() == PAYLOAD
            os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns + 1000000000))


def test_verified_handle_rejects_corrupt_bytes_before_yield(tmp_path):
    directory = cached(tmp_path, payload=b"x" * FILE.size)
    with pytest.raises(ValueError, match="integrity mismatch"):
        with cache.verified_file(directory / Path(FILE.path).name, FILE):
            pytest.fail("A corrupt source must never be exposed to a parser")


@pytest.mark.parametrize("configuration", ["other", "default"])
def test_configuration_and_split_changes_fail(monkeypatch, tmp_path, configuration):
    metadata = {
        "id": cache.REPOSITORY,
        "sha": REVISION,
        "cardData": {
            "configs": [
                {
                    "config_name": configuration,
                    "data_files": [{"split": "train", "path": "data/train-*"}],
                }
            ],
            "dataset_info": {"splits": [{"name": "test", "num_examples": 3}]},
        },
    }
    upstream(monkeypatch, metadata=metadata)
    with pytest.raises(ValueError, match="configuration|split"):
        prepare_source(EnronConfiguration(tmp_path, REVISION))
