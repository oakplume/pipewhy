# Contributing to PipeWhy

Use Python 3.14, Poetry 2.5.x, the committed lockfile and an in-project `.venv`.
The package build backend is `uv_build>=0.13.6,<0.14` with `build-backend = "uv_build"`.

Before submitting a change:

- Run `poetry run python tools/quality.py`. Black, ty, dependency auditing and
  meaningful pytest unit tests must pass. Coverage.py must measure at least 95%
  statements and combined coverage across all owned production Python, without
  exclusions or rounding a failing result upward.
- Run relevant integration tests with `poetry run python -m pytest tests/integration`.
- Build documentation with warnings treated as errors using
  `poetry run python tools/build_docs.py`.
- Build wheel and sdist with `poetry build`; check clean installed packages when
  changing packaging, dependencies or public entry points.
- Keep commits focused and describe the behavior, validation and limitations.

Use intent-bearing names, useful boundary annotations and consistent patterns.
Comments should explain constraints rather than repeat operations. Dependencies
must have a concrete use. Avoid duplicate implementations, uncalled components,
placeholders, vacuous assertions and swallowed errors. Direct execution guards
belong only to documented entry points. Preserve third-party attribution and
existing history. Do not store credentials or private data in source or reports.

Create an issue or proposed change in [GitHub](https://github.com/oakplume/pipewhy).
Include a minimal reproduction for bugs. Current package rights are proprietary;
contributing does not grant publication or redistribution rights.
