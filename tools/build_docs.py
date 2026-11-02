"""Build the warning-free HTML site and its portable offline archive."""

from pathlib import Path
import re
import shutil
import subprocess
import sys
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


def keep_used_font_icons(html: Path) -> None:
    used = set()
    for page in html.rglob("*.html"):
        if "_static" not in page.relative_to(html).parts:
            used.update(
                re.findall(r"\bfa-([a-z0-9-]+)\b", page.read_text(encoding="utf-8"))
            )
    stylesheet = html / "_static/styles/pydata-sphinx-theme.css"
    content = stylesheet.read_text(encoding="utf-8")

    def keep_rule(match: re.Match[str]) -> str:
        selectors = [
            f".fa-{name}"
            for name in re.findall(r"\.fa-([a-z0-9-]+)", match[1])
            if name in used
        ]
        return ",".join(selectors) + match[2] if selectors else ""

    content = re.sub(
        r'((?:\.fa-[a-z0-9-]+,?)+)(\{--fa:"[^"}]*"\})',
        keep_rule,
        content,
    )
    content = re.sub(r"/\*# sourceMappingURL=.*?\*/", "", content)
    stylesheet.write_text(content, encoding="utf-8")
    for relative in (
        "_static/styles/pydata-sphinx-theme.css.map",
        "_static/scripts/fontawesome.js",
        "_static/scripts/fontawesome.js.map",
        "_static/webpack-macros.html",
    ):
        (html / relative).unlink(missing_ok=True)


def package_html(source: Path, target: Path, *, include_archives: bool = False) -> None:
    if not (source / "index.html").is_file():
        raise FileNotFoundError(f"Documentation entry point missing: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(target, "w", compression=ZIP_DEFLATED) as archive:
        for path in sorted(source.rglob("*")):
            relative = path.relative_to(source)
            if path.is_file() and ".doctrees" not in relative.parts:
                if include_archives or path.suffix != ".zip":
                    entry = ZipInfo(relative.as_posix(), (1980, 1, 1, 0, 0, 0))
                    entry.compress_type = ZIP_DEFLATED
                    entry.external_attr = 0o100644 << 16
                    archive.writestr(entry, path.read_bytes())


def build_docs(root: Path) -> None:
    html = root / "docs/_build/html"
    if html.is_symlink() or html.resolve() != root.resolve() / "docs/_build/html":
        raise ValueError("Documentation output must stay inside its build directory")
    if html.exists():
        shutil.rmtree(html)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "sphinx",
            "-E",
            "-a",
            "-W",
            "--keep-going",
            "-b",
            "html",
            "-d",
            str(root / "docs/_build/doctrees"),
            str(root / "docs"),
            str(html),
        ],
        cwd=root,
        check=True,
    )
    keep_used_font_icons(html)
    archive = root / "dist/pipewhy-docs.zip"
    package_html(html, archive)
    (html / archive.name).write_bytes(archive.read_bytes())


if __name__ == "__main__":
    build_docs(Path(__file__).resolve().parents[1])
