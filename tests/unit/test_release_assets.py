from hashlib import sha256
from email.message import Message
import io
import json
from pathlib import Path
import runpy
import sys
import urllib.error
from zipfile import ZipFile

import pytest

from tools import release_assets


def write_manifest(directory, manifest):
    payload = json.dumps(manifest).encode()
    (directory / "release-manifest.json").write_bytes(payload)
    return sha256(payload).hexdigest()


def test_verifier_accepts_the_exact_approved_wheel(release_bundle):
    directory, manifest, digest = release_bundle
    assert release_assets.verify_assets(directory, digest, "v0.1.0.dev0") == manifest


@pytest.mark.parametrize(
    "change",
    [
        "manifest",
        "wheel",
        "extra",
        "version",
        "schema",
        "tag",
        "no-wheel",
        "posix-path",
        "windows-path",
    ],
)
def test_verifier_rejects_tampering_and_unapproved_payloads(release_bundle, change):
    directory, manifest, digest = release_bundle
    tag = "v0.1.0.dev0"
    if change == "manifest":
        digest = "0" * 64
    elif change == "wheel":
        next(directory.glob("*.whl")).write_bytes(b"changed")
    elif change == "extra":
        (directory / "unapproved.txt").write_text("must not be uploaded")
    elif change == "version":
        manifest["version"] = "unversioned"
        tag = "vunversioned"
    elif change == "schema":
        manifest["schema"] = 2
    elif change == "tag":
        tag = "v0.2.0"
    elif change == "no-wheel":
        manifest["files"] = {"source.tar.gz": "0" * 64}
        next(directory.glob("*.whl")).rename(directory / "source.tar.gz")
    else:
        manifest["files"] = {
            ("../escape.whl" if change == "posix-path" else "..\\escape.whl"): "0" * 64
        }
    if change not in {"manifest", "wheel", "extra"}:
        digest = write_manifest(directory, manifest)
    with pytest.raises(ValueError):
        release_assets.verify_assets(directory, digest, tag)


@pytest.mark.parametrize(
    "metadata",
    [
        "Name: another-package\nVersion: 0.1.0.dev0\n",
        "Name: pipewhy\nVersion: 0.2.0\n",
        "",
    ],
)
def test_wheel_metadata_is_bound_to_the_manifest(release_bundle, metadata):
    directory, manifest, _ = release_bundle
    wheel = next(directory.glob("*.whl"))
    with ZipFile(wheel, "w") as archive:
        if metadata:
            archive.writestr("pipewhy.dist-info/METADATA", metadata)
    manifest["files"][wheel.name] = sha256(wheel.read_bytes()).hexdigest()
    digest = write_manifest(directory, manifest)
    with pytest.raises(ValueError):
        release_assets.verify_assets(directory, digest, "v0.1.0.dev0")


@pytest.mark.parametrize("status", [404, 403])
def test_index_only_treats_not_found_as_an_unpublished_version(
    monkeypatch, release_bundle, status
):
    def unavailable(url, **kwargs):
        raise urllib.error.HTTPError(url, status, "response", Message(), None)

    monkeypatch.setattr(release_assets.urllib.request, "urlopen", unavailable)
    if status == 404:
        assert release_assets.pypi_upload_required(release_bundle[1]) is True
    else:
        with pytest.raises(urllib.error.HTTPError):
            release_assets.pypi_upload_required(release_bundle[1])


@pytest.mark.parametrize("state", ["same", "partial", "changed"])
def test_index_preflight_allows_only_identical_existing_files(
    monkeypatch, release_bundle, state
):
    manifest = release_bundle[1]
    files = (
        []
        if state == "partial"
        else [
            {
                "filename": name,
                "digests": {"sha256": digest if state == "same" else "0" * 64},
            }
            for name, digest in manifest["files"].items()
        ]
    )
    monkeypatch.setattr(
        release_assets.urllib.request,
        "urlopen",
        lambda *a, **k: io.BytesIO(json.dumps({"urls": files}).encode()),
    )
    if state == "changed":
        with pytest.raises(ValueError, match="different artifacts"):
            release_assets.pypi_upload_required(manifest)
    else:
        assert release_assets.pypi_upload_required(manifest) is (state == "partial")


@pytest.mark.parametrize("preflight", [False, True])
def test_supported_command_verifies_files_and_sets_only_a_boolean_output(
    monkeypatch, release_bundle, tmp_path, capsys, preflight
):
    directory, _, digest = release_bundle
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(
        release_assets.urllib.request,
        "urlopen",
        lambda *a, **k: io.BytesIO(b'{"urls": []}'),
    )
    arguments = [
        "release_assets.py",
        str(directory),
        "--manifest-sha256",
        digest,
        "--tag",
        "v0.1.0.dev0",
    ]
    if preflight:
        arguments.append("--pypi-preflight")
    monkeypatch.setattr(sys, "argv", arguments)
    runpy.run_path(str(Path(release_assets.__file__)), run_name="__main__")
    assert json.loads(capsys.readouterr().out)["version"] == "0.1.0.dev0"
    if preflight:
        assert output.read_text() == "publish_required=true\n"
    else:
        assert not output.exists()


@pytest.mark.parametrize(
    "kind", ["valid", "missing-index", "escape", "symlink", "existing"]
)
def test_hosting_unpacking_preserves_only_safe_prepared_content(tmp_path, kind):
    directory = tmp_path / "assets"
    directory.mkdir()
    output = tmp_path / "site"
    config = tmp_path / "deploy.json"
    with ZipFile(directory / "site.zip", "w") as archive:
        if kind != "missing-index":
            archive.writestr("index.html", "<title>PipeWhy</title>")
        if kind == "escape":
            archive.writestr("../outside.txt", "must not escape")
        if kind == "symlink":
            from zipfile import ZipInfo

            info = ZipInfo("linked")
            info.external_attr = 0o120777 << 16
            archive.writestr(info, "outside")
    if kind == "existing":
        output.mkdir()
    if kind == "valid":
        release_assets.extract_site(directory, output, config)
        assert (output / "index.html").read_text() == "<title>PipeWhy</title>"
        deployed = json.loads(config.read_text())
        assert deployed["hosting"]["site"] == "pipewhy-68315"
        assert deployed["hosting"]["public"] == str(output.resolve())
    else:
        with pytest.raises((ValueError, FileExistsError)):
            release_assets.extract_site(directory, output, config)
        assert not config.exists()
        assert not (tmp_path / "outside.txt").exists()


def test_source_digest_is_independent_of_checkout_location_and_binds_bytes(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    for root in (first, second):
        (root / "package.py").write_text("VERSION = 1\n")
    assert release_assets.tree_digest(first) == release_assets.tree_digest(second)
    (second / "package.py").write_text("VERSION = 2\n")
    assert release_assets.tree_digest(first) != release_assets.tree_digest(second)
