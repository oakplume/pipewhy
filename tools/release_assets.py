"""Verify immutable release files before promoting a prepared release."""

import argparse
from email.parser import BytesParser
from hashlib import sha256
import json
import os
from pathlib import Path, PureWindowsPath
import re
import urllib.error
import urllib.request
import stat
import subprocess
from zipfile import ZipFile


def tree_digest(root: Path, paths: tuple[str, ...] | None = None) -> str:
    digest = sha256()
    candidates = (
        (root / item for item in paths) if paths is not None else root.rglob("*")
    )
    for path in sorted(candidates):
        if ".git" in path.relative_to(root).parts:
            continue
        if path.is_symlink():
            raise ValueError(f"Symlinks cannot be delivered: {path.name}")
        if path.is_file():
            relative = path.relative_to(root).as_posix().encode()
            payload = path.read_bytes()
            digest.update(len(relative).to_bytes(8, "big") + relative)
            digest.update(len(payload).to_bytes(8, "big") + payload)
    return digest.hexdigest()


def verify_assets(directory: Path, expected_manifest: str, tag: str) -> dict:
    manifest_path = directory / "release-manifest.json"
    if manifest_path.is_symlink():
        raise ValueError("Manifest must not be a symlink")
    payload = manifest_path.read_bytes()
    if sha256(payload).hexdigest() != expected_manifest:
        raise ValueError("Release manifest does not match the approved digest")
    manifest = json.loads(payload)
    if manifest["schema"] != 1 or tag != "v" + manifest["version"]:
        raise ValueError("Release tag and manifest version disagree")
    if not re.fullmatch(
        r"[0-9]+\.[0-9]+\.[0-9]+(?:\.(?:dev|post)[0-9]+)?", manifest["version"]
    ):
        raise ValueError("Unsupported release version")
    files = manifest["files"]
    if not files or not all(
        isinstance(name, str)
        and Path(name).name == name
        and PureWindowsPath(name).name == name
        for name in files
    ):
        raise ValueError("Release file names must be plain basenames")
    if {path.name for path in directory.iterdir()} != set(files) | {
        "release-manifest.json"
    }:
        raise ValueError("Release directory contains unapproved files")
    wheels = [name for name in files if name.endswith(".whl")]
    if len(wheels) != 1:
        raise ValueError("Exactly one wheel is required")
    for name, digest in files.items():
        path = directory / name
        if path.is_symlink() or sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"Release asset changed: {name}")
    with ZipFile(directory / wheels[0]) as wheel:
        entries = [
            name for name in wheel.namelist() if name.endswith(".dist-info/METADATA")
        ]
        if len(entries) != 1:
            raise ValueError("Wheel must have exactly one package metadata record")
        metadata = BytesParser().parsebytes(wheel.read(entries[0]))
    if metadata["Name"] != "pipewhy" or metadata["Version"] != manifest["version"]:
        raise ValueError("Wheel package identity disagrees with the release")
    return manifest


def pypi_upload_required(manifest: dict) -> bool:
    url = "https://pypi.org/pypi/pipewhy/" + manifest["version"] + "/json"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            published = json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return True
        raise
    existing = {
        item["filename"]: item["digests"]["sha256"] for item in published["urls"]
    }
    for name, digest in existing.items():
        if manifest["files"].get(name) != digest:
            raise ValueError(
                "Published version contains different artifacts; choose a new version"
            )
    packages = {
        name: digest
        for name, digest in manifest["files"].items()
        if name.endswith((".whl", ".tar.gz"))
    }
    return existing != packages


def extract_site(directory: Path, output: Path, config_path: Path) -> None:
    if output.exists():
        raise FileExistsError("Site extraction requires a new destination")
    with ZipFile(directory / "site.zip") as archive:
        for entry in archive.infolist():
            target = (output / entry.filename).resolve()
            if not target.is_relative_to(output.resolve()) or stat.S_ISLNK(
                entry.external_attr >> 16
            ):
                raise ValueError("Site archive contains an unsafe path")
        if "index.html" not in archive.namelist():
            raise ValueError("Site archive has no entry point")
        archive.extractall(output)
    configuration = json.loads(
        (Path(__file__).resolve().parents[1] / "firebase.json").read_text(
            encoding="utf-8"
        )
    )
    if configuration["hosting"]["site"] != "pipewhy-68315":
        raise ValueError("Unexpected documentation Hosting site")
    configuration["hosting"]["public"] = str(output.resolve())
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text(json.dumps(configuration), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--pypi-preflight", action="store_true")
    parser.add_argument("--extract-site", type=Path)
    parser.add_argument("--firebase-config", type=Path)
    parser.add_argument("--checkout", type=Path)
    args = parser.parse_args()
    manifest = verify_assets(args.directory, args.manifest_sha256, args.tag)
    if args.checkout:
        files = tuple(
            filter(
                None,
                subprocess.check_output(["git", "ls-files", "-z"], cwd=args.checkout)
                .decode()
                .split("\x00"),
            )
        )
        if tree_digest(args.checkout, files) != manifest["source_digest"]:
            raise ValueError("Checked-out source differs from the approved release")
    if args.extract_site:
        if args.firebase_config is None:
            raise ValueError("Hosting configuration output is required")
        extract_site(args.directory, args.extract_site, args.firebase_config)
    if args.pypi_preflight:
        required = pypi_upload_required(manifest)
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
            output.write(f"publish_required={str(required).lower()}\n")
    print(
        json.dumps(
            {
                "version": manifest["version"],
                "verified_files": sorted(manifest["files"]),
            }
        )
    )


if __name__ == "__main__":
    main()
