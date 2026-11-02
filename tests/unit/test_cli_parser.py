from importlib.metadata import version
from pathlib import Path

import pytest

from pipewhy.cli.parser import build_parser, parse_command
from pipewhy.fingerprint.records import Mode
from pipewhy.lineage import Relation
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.query import ArtifactSelector

BEFORE, AFTER = "a" * 32, "b" * 32


@pytest.mark.parametrize("commands", [("scan", "scan"), ("unknown",)])
def test_parser_command_registration_rejects_duplicates_and_unpublished_names(commands):
    with pytest.raises(ValueError, match="unique published"):
        build_parser(enabled_commands=commands)


def test_implemented_command_subset_omits_other_commands_before_dispatch(capsys):
    parser = build_parser(enabled_commands=("scan",))
    assert "Capture one explicitly" in parser.format_help()
    with pytest.raises(SystemExit) as stopped:
        parse_command(
            ["diff", BEFORE, AFTER, "--store", "offline"], enabled_commands=("scan",)
        )
    assert stopped.value.code == 2
    assert "invalid choice" in capsys.readouterr().err


def test_scan_grammar_pins_config_version_scope_profile_and_backend():
    options = parse_command(
        ["scan", "local", "--config", "offline.toml", "--source-version", "baseline-v1"]
    )
    assert options.operation == "scan" and options.source == "local"
    assert (
        options.config == Path("offline.toml")
        and options.source_version == "baseline-v1"
    )
    assert (
        options.scope == 0
        and options.profile is Profile.STRICT
        and options.mode is Mode.MULTISET
    )
    assert (
        options.backend == "reference"
        and options.batch_size == 1024
        and options.retain == "dataset"
    )
    assert (
        options.format == "text"
        and options.width == 100
        and options.ascii_only is False
    )
    assert options.max_output_bytes == 8388608 and options.selector is None


@pytest.mark.parametrize(
    "selection,expected",
    [
        (["--artifact-id", "0"], ArtifactSelector(artifact_id=0)),
        (["--artifact-name", ""], ArtifactSelector(name="")),
        (["--artifact-name", "001"], ArtifactSelector(name="001")),
        (
            ["--artifact-path", '["fixture","slash/name",""]'],
            ArtifactSelector(path=("fixture", "slash/name", "")),
        ),
    ],
)
def test_diff_selectors_preserve_exact_id_name_and_path_roles(selection, expected):
    options = parse_command(["diff", BEFORE, AFTER, "--store", "offline", *selection])
    assert (
        options.operation == "diff"
        and options.before == BEFORE
        and options.after == AFTER
    )
    assert options.selector == expected and options.resolution == "dataset"
    assert options.limit == 1000 and options.cursor is None


def test_graph_grammar_has_explicit_depth_direction_and_relation_filter():
    options = parse_command(
        [
            "lineage",
            AFTER,
            "--artifact-id",
            "2",
            "--config",
            "offline.toml",
            "--direction",
            "reverse",
            "--all-depths",
            "--relations",
            "derived,copy,copy",
        ]
    )
    assert options.depth is None and options.direction == "reverse"
    assert options.relations == (Relation.COPY, Relation.DERIVED)
    zero = parse_command(
        [
            "lineage",
            AFTER,
            "--artifact-id",
            "0",
            "--store",
            "s",
            "--depth",
            "0",
            "--relations",
            "none",
        ]
    )
    assert zero.depth == 0 and zero.relations == ()


def test_incident_policy_is_explicit_or_loaded_and_preserves_bounds():
    options = parse_command(
        [
            "why",
            BEFORE,
            AFTER,
            "--store",
            "s",
            "--incident-window-ns",
            "10",
            "--incident-clock",
            "observer-clock",
            "--save-registry",
            "c" * 32,
            "--event-limit",
            "2",
            "--support-limit",
            "3",
            "--max-key-bytes",
            "999",
        ]
    )
    assert options.operation == "why" and options.incident_window_ns == 10
    assert (
        options.incident_clock == "observer-clock" and options.save_registry == "c" * 32
    )
    assert (
        options.event_limit == 2
        and options.support_limit == 3
        and options.max_key_bytes == 999
    )
    loaded = parse_command(
        ["why", BEFORE, AFTER, "--store", "s", "--registry-snapshot", "d" * 32]
    )
    assert loaded.incident_window_ns is None and loaded.incident_clock is None


def test_integrity_and_all_export_families_have_canonical_operations():
    report = parse_command(
        [
            "report",
            "integrity",
            BEFORE,
            AFTER,
            "--store",
            "s",
            "--impact-from-id",
            "0",
            "--impact-from-id",
            "2",
        ]
    )
    assert report.operation == "integrity" and report.impact_from_id == [0, 2]
    for family, operation, operands, selection in [
        ("snapshot", "snapshot", [AFTER], []),
        ("diff", "diff", [BEFORE, AFTER], []),
        ("lineage", "lineage", [AFTER], ["--artifact-name", "A"]),
        (
            "incidents",
            "incident",
            [BEFORE, AFTER],
            ["--incident-window-ns", "10", "--incident-clock", "clock"],
        ),
        ("impact", "impact", [BEFORE, AFTER], ["--artifact-id", "1"]),
        ("report", "integrity", [BEFORE, AFTER], []),
    ]:
        parsed = parse_command(
            [
                "export",
                family,
                *operands,
                "--format",
                "json",
                "--store",
                "s",
                *selection,
            ]
        )
        assert parsed.operation == operation and parsed.format == "json"


def test_machine_formats_and_companion_constraints_are_validated_before_io():
    csv = parse_command(
        [
            "diff",
            BEFORE,
            AFTER,
            "--store",
            "s",
            "--format",
            "csv",
            "--metadata",
            "output.metadata.json",
        ]
    )
    assert csv.metadata == Path("output.metadata.json") and csv.output is None
    file_csv = parse_command(
        [
            "export",
            "snapshot",
            AFTER,
            "--store",
            "s",
            "--format",
            "csv",
            "--output",
            "out.csv",
            "--overwrite",
        ]
    )
    assert file_csv.overwrite and file_csv.output == Path("out.csv")
    dot = parse_command(
        ["lineage", AFTER, "--artifact-id", "1", "--store", "s", "--format", "dot"]
    )
    assert dot.format == "dot"


@pytest.mark.parametrize(
    "extra",
    [
        ["--limit", "0"],
        ["--limit", "100001"],
        ["--limit", "01"],
        ["--limit", "-1"],
        ["--artifact-id", str(NULL_ID)],
        ["--artifact-id", str(NULL_ID + 1)],
        ["--artifact-id", "١"],
        ["--artifact-path", "{}"],
        ["--artifact-path", "[]"],
        ["--artifact-path", "[1]"],
        ["--artifact-path", "["],
        ["--max-label-bytes", "0"],
        ["--width", "39"],
        ["--width", "241"],
        ["--max-output-bytes", "0"],
        ["--artifact-id", "1", "--artifact-name", "A"],
        ["--artifact-name", "\ud800"],
        ["--format", "dot"],
        ["--format", "json", "--ascii"],
        ["--format", "json", "--width", "80"],
        ["--format", "json", "--max-output-bytes", "1000"],
        ["--format", "csv"],
        ["--metadata", "out.json"],
    ],
)
def test_invalid_query_grammar_exits_usage_without_opening_anything(extra, capsys):
    with pytest.raises(SystemExit) as error:
        parse_command(["diff", BEFORE, AFTER, "--store", "offline", *extra])
    assert error.value.code == 2
    output = capsys.readouterr()
    assert not output.out and "error:" in output.err


@pytest.mark.parametrize(
    "arguments",
    [
        ["scan", "local", "--config", "cfg", "--source-version", "latest"],
        ["scan", "local", "--config", "", "--source-version", "baseline-v1"],
        [
            "scan",
            "local",
            "--config",
            "cfg",
            "--source-version",
            "baseline-v1",
            "--backend",
            "tpu",
        ],
        ["diff", "A" * 32, AFTER, "--store", "s"],
        ["diff", BEFORE, AFTER],
        [
            "lineage",
            AFTER,
            "--store",
            "s",
            "--artifact-id",
            "1",
            "--all-depths",
            "--depth",
            "1",
        ],
        [
            "lineage",
            AFTER,
            "--store",
            "s",
            "--artifact-id",
            "1",
            "--relations",
            "copy,none",
        ],
        ["lineage", AFTER, "--store", "s"],
        ["why", BEFORE, AFTER, "--store", "s"],
        ["why", BEFORE, AFTER, "--store", "s", "--incident-window-ns", "10"],
        [
            "why",
            BEFORE,
            AFTER,
            "--store",
            "s",
            "--incident-window-ns",
            "10",
            "--incident-clock",
            "",
        ],
        ["export", "snapshot", AFTER, "--store", "s"],
        ["report"],
    ],
)
def test_invalid_command_combinations_fail_as_usage(arguments, capsys):
    with pytest.raises(SystemExit) as error:
        parse_command(arguments)
    assert error.value.code == 2 and "error:" in capsys.readouterr().err


def test_no_arguments_help_and_version_need_no_config_store_or_backend(capsys):
    assert parse_command([]).command is None
    with pytest.raises(SystemExit) as error:
        parse_command(["--help"])
    assert error.value.code == 0 and "scan" in capsys.readouterr().out
    with pytest.raises(SystemExit) as error:
        parse_command(["--version"])
    assert error.value.code == 0 and capsys.readouterr().out.strip() == version(
        "pipewhy"
    )
