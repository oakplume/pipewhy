from pathlib import Path

from pipewhy.adapters.orc import OrcSource
from pipewhy.cli.config import load_configuration


def test_documented_orc_configuration_loads_without_opening_source(tmp_path):
    page = (Path(__file__).parents[2] / "docs/user_guide/orc.rst").read_text(
        encoding="utf-8"
    )
    block = page.split(".. code-block:: toml\n", 1)[1].split("Supply the lowercase", 1)[
        0
    ]
    text = "\n".join(
        line[3:] if line.startswith("   ") else line for line in block.splitlines()
    )
    config = tmp_path / "pipewhy.toml"
    config.write_text(text, encoding="utf-8")
    source = load_configuration(config).sources["orders"]
    assert isinstance(source, OrcSource)
    assert source.schema.fields[0].kind == "int64"
    assert not source.path.exists()
