from importlib.metadata import version as _package_version

project = "PipeWhy"
release = _package_version("pipewhy")
version = release
copyright = "2026, PipeWhy contributors. All rights reserved"
extensions = ["sphinx.ext.autodoc", "myst_parser", "sphinx_design"]
source_suffix = {".rst": "restructuredtext", ".md": "markdown"}
exclude_patterns = ["_build"]
html_theme = "pydata_sphinx_theme"
html_title = f"PipeWhy {release} documentation"
html_static_path = ["_static"]
templates_path = ["_templates"]
html_css_files = ["pipewhy.css"]
html_logo = "_static/pipewhy.svg"
html_theme_options = {
    "logo": {
        "image_light": "_static/pipewhy.svg",
        "image_dark": "_static/pipewhy-dark.svg",
    },
    "navbar_start": ["navbar-logo"],
    "navbar_end": ["theme-switcher", "navbar-icon-links"],
    "icon_links": [
        {
            "name": "Source on GitHub",
            "url": "https://github.com/oakplume/pipewhy",
            "icon": "fa-solid fa-code-branch",
        }
    ],
    "navigation_depth": 3,
    "show_prev_next": True,
    "show_toc_level": 2,
    "footer_start": ["copyright"],
    "footer_end": ["sphinx-version", "theme-version"],
}
html_sidebars = {"index": []}
html_context = {"default_mode": "auto"}
autodoc_typehints = "description"
autodoc_member_order = "bysource"
