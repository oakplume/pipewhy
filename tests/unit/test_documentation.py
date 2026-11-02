from importlib.metadata import version
from pathlib import Path
import runpy
import os
import subprocess
from zipfile import ZipFile

import pytest

from tools import build_docs


def test_site_uses_installed_version_and_offline_theme_assets():
    config = runpy.run_path(str(Path(__file__).resolve().parents[2] / "docs/conf.py"))
    assert config["project"] == "PipeWhy"
    assert config["release"] == version("pipewhy")
    assert config["version"] == config["release"]
    assert config["html_theme"] == "pydata_sphinx_theme"
    assert config["html_static_path"] == ["_static"]
    assert config["templates_path"] == ["_templates"]
    assert config["html_css_files"] == ["pipewhy.css"]


def test_archive_preserves_site_paths_without_build_cache_or_recursive_archives(
    tmp_path,
):
    html = tmp_path / "html"
    (html / "_static").mkdir(parents=True)
    (html / ".doctrees").mkdir()
    (html / "index.html").write_text("<title>PipeWhy</title>")
    (html / "_static/theme.css").write_text("body { color: navy; }")
    (html / ".doctrees/index.doctree").write_bytes(b"not a page")
    (html / "pipewhy-docs.zip").write_bytes(b"previous build")
    archive = tmp_path / "dist/site.zip"
    build_docs.package_html(html, archive)
    with ZipFile(archive) as packaged:
        assert set(packaged.namelist()) == {"index.html", "_static/theme.css"}
        assert packaged.read("_static/theme.css") == b"body { color: navy; }"


def test_archive_rejects_incomplete_site_before_overwriting_existing_output(tmp_path):
    archive = tmp_path / "existing.zip"
    archive.write_bytes(b"keep previous output")
    with pytest.raises(FileNotFoundError, match="entry point missing"):
        build_docs.package_html(tmp_path / "missing", archive)
    assert archive.read_bytes() == b"keep previous output"


def test_builder_fails_on_sphinx_error_without_publishing_archive(
    monkeypatch, tmp_path
):
    def fail(command, *, cwd, check):
        assert cwd == tmp_path
        assert check is True
        assert "-W" in command
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(build_docs.subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        build_docs.build_docs(tmp_path)
    assert not (tmp_path / "dist/pipewhy-docs.zip").exists()


def test_cli_builds_and_links_the_same_offline_archive(monkeypatch, tmp_path):
    html = tmp_path / "docs/_build/html"
    script = Path(build_docs.__file__)

    def compile_site(command, *, cwd, check):
        assert command[:3] == [build_docs.sys.executable, "-m", "sphinx"]
        assert command[-2:] == [str(tmp_path / "docs"), str(html)]
        assert cwd == tmp_path
        assert check is True
        html.mkdir(parents=True)
        (html / "index.html").write_text('<a href="pipewhy-docs.zip">Download</a>')
        (html / "_static/styles").mkdir(parents=True)
        (html / "_static/styles/pydata-sphinx-theme.css").write_text(
            "body { color: navy; }"
        )

    monkeypatch.setattr(build_docs.subprocess, "run", compile_site)
    monkeypatch.setattr(build_docs.sys, "argv", ["tools/build_docs.py"])
    resolve = Path.resolve
    monkeypatch.setattr(
        Path,
        "resolve",
        lambda self: (
            tmp_path / "tools/build_docs.py" if self == script else resolve(self)
        ),
    )
    runpy.run_path(str(script), run_name="__main__")
    archive = tmp_path / "dist/pipewhy-docs.zip"
    assert archive.read_bytes() == (html / "pipewhy-docs.zip").read_bytes()
    with ZipFile(archive) as packaged:
        assert packaged.read("index.html") == b'<a href="pipewhy-docs.zip">Download</a>'


def test_font_icons_keep_used_glyphs_without_svg_registry_or_debug_payloads(tmp_path):
    (tmp_path / "_static/styles").mkdir(parents=True)
    (tmp_path / "_static/scripts").mkdir()
    (tmp_path / "index.html").write_text('<i class="fa-solid fa-book"></i>')
    stylesheet = tmp_path / "_static/styles/pydata-sphinx-theme.css"
    stylesheet.write_text(
        '.fa-unreferenced-lead,.fa-book,.fa-unreferenced-trail{--fa:"\\f02d"}'
        '.fa-unused-brand,.fa-other-unused{--fa:"\\ffff"}'
        "body{color:navy}/*# sourceMappingURL=pydata-sphinx-theme.css.map */"
    )
    for relative in (
        "_static/styles/pydata-sphinx-theme.css.map",
        "_static/scripts/fontawesome.js",
        "_static/scripts/fontawesome.js.map",
        "_static/webpack-macros.html",
    ):
        (tmp_path / relative).write_text("unused build payload")
    build_docs.keep_used_font_icons(tmp_path)
    assert stylesheet.read_text() == '.fa-book{--fa:"\\f02d"}body{color:navy}'
    assert sorted(path.name for path in tmp_path.rglob("*") if path.is_file()) == [
        "index.html",
        "pydata-sphinx-theme.css",
    ]


def test_missing_theme_stylesheet_fails_instead_of_silently_skipping_pruning(tmp_path):
    with pytest.raises(FileNotFoundError):
        build_docs.keep_used_font_icons(tmp_path)


def test_portable_site_archives_are_reproducible_and_can_include_offline_downloads(
    tmp_path,
):
    source = tmp_path / "site"
    source.mkdir()
    (source / "index.html").write_text("<title>PipeWhy</title>")
    (source / "download.zip").write_bytes(b"offline download")
    first, second = tmp_path / "first.zip", tmp_path / "second.zip"
    build_docs.package_html(source, first, include_archives=True)
    os.utime(source / "index.html", (1700000000, 1700000000))
    build_docs.package_html(source, second, include_archives=True)
    assert first.read_bytes() == second.read_bytes()
    with ZipFile(first) as archive:
        assert set(archive.namelist()) == {"index.html", "download.zip"}
        assert archive.getinfo("index.html").date_time == (1980, 1, 1, 0, 0, 0)


def test_rebuild_drops_removed_pages_and_downloads_before_packaging(
    monkeypatch, tmp_path
):
    html = tmp_path / "docs/_build/html"
    html.mkdir(parents=True)
    (html / "obsolete.html").write_text("removed page")
    (html / "previous-download.txt").write_text("removed download")

    def compile_site(command, **kwargs):
        assert not html.exists()
        (html / "_static/styles").mkdir(parents=True)
        (html / "index.html").write_text("<title>Current site</title>")
        (html / "_static/styles/pydata-sphinx-theme.css").write_text("body{color:navy}")

    monkeypatch.setattr(build_docs.subprocess, "run", compile_site)
    build_docs.build_docs(tmp_path)
    with ZipFile(tmp_path / "dist/pipewhy-docs.zip") as archive:
        assert set(archive.namelist()) == {
            "index.html",
            "_static/styles/pydata-sphinx-theme.css",
        }


def test_rebuild_refuses_redirected_output_before_removing_files(monkeypatch, tmp_path):
    html = tmp_path / "docs/_build/html"
    html.mkdir(parents=True)
    sentinel = html / "keep.txt"
    sentinel.write_text("preserve")
    resolve = Path.resolve
    monkeypatch.setattr(
        Path,
        "resolve",
        lambda self: tmp_path / "outside" if self == html else resolve(self),
    )
    with pytest.raises(ValueError, match="inside its build directory"):
        build_docs.build_docs(tmp_path)
    assert sentinel.read_text() == "preserve"
