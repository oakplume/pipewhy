<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://pipewhy-68315.web.app/_static/pipewhy-dark.svg">
    <img src="https://pipewhy-68315.web.app/_static/pipewhy.svg" alt="PipeWhy" width="280">
  </picture>
</div>

# PipeWhy: data integrity and lineage diagnostics

**Capture data. Detect drift. Follow the evidence.**

[![Python](https://pipewhy-68315.web.app/badges/python.svg)](https://pypi.org/project/pipewhy/)
[![Build](https://pipewhy-68315.web.app/badges/build.svg)](https://github.com/oakplume/pipewhy/actions)
[![Tests](https://pipewhy-68315.web.app/badges/tests.svg)](https://pipewhy-68315.web.app/quality/)
[![Coverage](https://pipewhy-68315.web.app/badges/coverage.svg)](https://pipewhy-68315.web.app/quality/)
[![Black](https://pipewhy-68315.web.app/badges/black.svg)](https://github.com/oakplume/pipewhy/blob/main/pyproject.toml)
[![Typing](https://pipewhy-68315.web.app/badges/typing.svg)](https://github.com/oakplume/pipewhy/blob/main/pyproject.toml)

[![Documentation](https://pipewhy-68315.web.app/badges/docs.svg)](https://pipewhy-68315.web.app/)
[![Package](https://pipewhy-68315.web.app/badges/package.svg)](https://pypi.org/project/pipewhy/)

PipeWhy compares versioned data with typed normalization, composable
fingerprints and immutable snapshots. Reports keep missing data and
unknown lineage visible. Strict representation is the default; logical equality
is opt-in. Fingerprints detect accidental drift and corruption.

## Start a capture

Python 3.14 is required. The core package has no runtime dependencies.

```console
python -m pip install --pre pipewhy
pipewhy --help
```

Start with the [fixture quickstart](docs/getting_started/quickstart.md).
Optional `cpu`, `cuda` and `enron` extras provide native execution and the pinned
Enron connector; [installation](docs/getting_started/installation.md) covers them.
CUDA is experimental and has separate hardware requirements.

## Explore the evidence

- Compare retained snapshots and investigate changes through declared lineage.
- Query retained captures and export checksummed reports.
- Resume local workers from durable attempts.

Read the [user guide](https://pipewhy-68315.web.app/user_guide/) and
[API reference](https://pipewhy-68315.web.app/reference/), or download the
[offline documentation](https://pipewhy-68315.web.app/pipewhy-docs.zip).

## Work on the project

Use Poetry 2.5.x and the project `.venv`. The [developer guide](docs/development/contributing.md)
covers setup, Black, ty, dependency checks and the 95% unit-coverage requirement.
See [building docs](docs/development/documentation.md) for local previews.

[Source and issues](https://github.com/oakplume/pipewhy) require repository access.

## License

Version `0.1.0.dev0` is a development prerelease with `LicenseRef-Proprietary`
metadata. Redistribution rights have not been granted.
