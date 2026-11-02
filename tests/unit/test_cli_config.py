from dataclasses import FrozenInstanceError
import json
import tomllib

import pytest

from pipewhy.cli.config import load_configuration


def test_config_resolves_relative_to_file_without_connecting_or_creating_sources(
    tmp_path, monkeypatch
):
    directory = tmp_path / "configuration"
    directory.mkdir()
    selected = directory / "pipewhy.toml"
    selected.write_text(
        'schema_version = 1\n[store]\npath = "../snapshots"\n[sources.local]\nkind = "local-fixture"\npath = "../offline-fixture"\n',
        encoding="utf-8",
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    config = load_configuration(selected)
    assert config.store == tmp_path / "snapshots"
    assert config.sources["local"].path == tmp_path / "offline-fixture"
    assert config.sources["local"].kind == "local-fixture"
    assert not config.store.exists() and not config.sources["local"].path.exists()
    assert not hasattr(config.sources, "__setitem__")
    with pytest.raises(FrozenInstanceError):
        setattr(config, "store", tmp_path)


def test_query_only_config_can_have_no_sources_and_absolute_store(tmp_path):
    selected = tmp_path / "config.toml"
    store = tmp_path / "absolute-store"
    selected.write_text(
        "schema_version = 1\nsources = {}\n[store]\npath = "
        + json.dumps(store.as_posix())
        + "\n",
        encoding="utf-8",
    )
    config = load_configuration(selected)
    assert config.store == store and not config.sources


@pytest.mark.parametrize(
    "text,message",
    [
        ('schema_version = true\nstore={path="s"}\nsources={}\n', "schema_version"),
        ('schema_version = 2\nstore={path="s"}\nsources={}\n', "schema_version"),
        ('schema_version = 1\nstore={path="s"}\n', "configuration fields"),
        (
            'schema_version = 1\nstore={path="s"}\nsources={}\nextra=1\n',
            "configuration fields",
        ),
        ('schema_version = 1\nstore="s"\nsources={}\n', "store fields"),
        ('schema_version = 1\nstore={path="s", extra=1}\nsources={}\n', "store fields"),
        ("schema_version = 1\nstore={path=false}\nsources={}\n", "paths require"),
        ('schema_version = 1\nstore={path=""}\nsources={}\n', "paths require"),
        ('schema_version = 1\nstore={path="s"}\nsources=[]\n', "named table"),
        (
            'schema_version = 1\nstore={path="s"}\n[sources.""]\nkind="local-fixture"\npath="f"\n',
            "names must",
        ),
        (
            'schema_version = 1\nstore={path="s"}\n[sources.local]\nkind="sql"\npath="f"\n',
            "source kind",
        ),
        (
            'schema_version = 1\nstore={path="s"}\n[sources.local]\nkind="local-fixture"\npath=false\n',
            "paths require",
        ),
        (
            'schema_version = 1\nstore={path="s"}\n[sources.local]\nkind="local-fixture"\npath="f"\npassword="DO-NOT-ECHO"\n',
            "source fields",
        ),
    ],
)
def test_bad_config_fields_fail_without_dumping_values(tmp_path, text, message):
    selected = tmp_path / "bad.toml"
    selected.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match=message) as error:
        load_configuration(selected)
    assert "DO-NOT-ECHO" not in str(error.value)


def test_missing_malformed_duplicate_and_non_utf8_files_fail_explicitly(tmp_path):
    selected = tmp_path / "bad.toml"
    with pytest.raises(FileNotFoundError):
        load_configuration(selected)
    selected.write_text("schema_version=1\nschema_version=2\n", encoding="utf-8")
    with pytest.raises(tomllib.TOMLDecodeError):
        load_configuration(selected)
    selected.write_bytes(b"\xff")
    with pytest.raises(UnicodeDecodeError):
        load_configuration(selected)
