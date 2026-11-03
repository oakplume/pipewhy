"""Pure command grammar and validation; parsing never performs source/store I/O."""

import argparse
from importlib.metadata import version
import json
import re
from pathlib import Path

from pipewhy.adapters.local.source import SOURCE_VERSIONS
from pipewhy.fingerprint.records import Mode
from pipewhy.lineage.graph import Relation
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.query import ArtifactSelector
from pipewhy.query.paging import decode_cursor
from pipewhy.snapshots.manifest import snapshot_id


def _source_version(text):
    if (
        text not in SOURCE_VERSIONS
        and re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", text) is None
    ):
        raise argparse.ArgumentTypeError(
            "Expected a fixture version, full Git revision, or lowercase SHA-256 digest"
        )
    return text


def _uint(text):
    if not text.isascii() or not text.isdecimal() or not 1 <= len(text) <= 20:
        raise argparse.ArgumentTypeError("Expected canonical uint64 decimal integer")
    number = int(text)
    if str(number) != text or number > NULL_ID:
        raise argparse.ArgumentTypeError("Expected canonical uint64 decimal integer")
    return number


def _id(text):
    value = _uint(text)
    if value == NULL_ID:
        raise argparse.ArgumentTypeError("Artifact IDs cannot use NULL_ID")
    return value


def _positive(text):
    value = _uint(text)
    if value == 0:
        raise argparse.ArgumentTypeError("Expected positive uint64 integer")
    return value


def _limit(text):
    value = _positive(text)
    if value > 100000:
        raise argparse.ArgumentTypeError("Limit must be from 1 through 100000")
    return value


def _width(text):
    value = _uint(text)
    if not 40 <= value <= 240:
        raise argparse.ArgumentTypeError("Text width must be from 40 through 240")
    return value


def _snapshot(text):
    try:
        return snapshot_id(text)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def _file(text):
    if not text:
        raise argparse.ArgumentTypeError("Expected an explicit path")
    return Path(text)


def _artifact_path(text):
    try:
        value = json.loads(text)
        if type(value) is not list:
            raise ValueError("Artifact paths require a JSON array of strings")
        selector = ArtifactSelector(path=tuple(value))
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    return selector.path


def _relations(text):
    choices = {member.name.lower(): member for member in Relation}
    if text == "none":
        return ()
    if any(part not in choices for part in text.split(",")):
        raise argparse.ArgumentTypeError(
            "Relations require copy,transform,derived or none"
        )
    return tuple(sorted({choices[part] for part in text.split(",")}))


def _cursor_token(text):
    try:
        _, position = decode_cursor(text)
        if position == 0:
            raise ValueError("Query cursor position must be positive")
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    return text


def _output(parser, formats, *, export=False):
    parser.add_argument(
        "--format", choices=formats, default=None if export else "text", required=export
    )
    parser.add_argument("--output", type=_file)
    parser.add_argument("--metadata", type=_file)
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--ascii", dest="ascii_only", action="store_true", default=None)
    parser.add_argument("--width", type=_width, default=None)
    parser.add_argument("--max-output-bytes", type=_positive, default=None)


def _selection(parser, required=False):
    group = parser.add_mutually_exclusive_group(required=required)
    group.add_argument("--artifact-id", type=_id)
    group.add_argument("--artifact-name")
    group.add_argument("--artifact-path", type=_artifact_path)


def _query(parser, formats, *, export=False):
    store = parser.add_mutually_exclusive_group(required=True)
    store.add_argument("--store", type=_file)
    store.add_argument("--config", type=_file)
    parser.add_argument("--limit", type=_limit, default=1000)
    parser.add_argument("--cursor", type=_cursor_token)
    parser.add_argument("--max-label-bytes", type=_positive, default=1048576)
    _output(parser, formats, export=export)


def _graph(parser):
    parser.add_argument(
        "--direction", choices=("forward", "reverse"), default="forward"
    )
    depth = parser.add_mutually_exclusive_group()
    depth.add_argument("--depth", type=_uint, default=1)
    depth.add_argument("--all-depths", action="store_true")
    parser.add_argument("--relations", type=_relations, default=tuple(Relation))


def _incidents(parser):
    parser.add_argument("--registry-snapshot", type=_snapshot)
    parser.add_argument("--save-registry", type=_snapshot)
    parser.add_argument("--incident-window-ns", type=_positive)
    parser.add_argument("--incident-clock")
    parser.add_argument("--event-limit", type=_limit, default=1000)
    parser.add_argument("--support-limit", type=_limit, default=1000)
    parser.add_argument("--max-key-bytes", type=_positive, default=1048576)


def _read_command(parser, operation, *, export=False):
    parser.set_defaults(operation=operation)
    if operation in ("snapshot", "lineage"):
        parser.add_argument("snapshot", type=_snapshot)
    else:
        parser.add_argument("before", type=_snapshot)
        parser.add_argument("after", type=_snapshot)
    _query(
        parser,
        (
            ("text", "json", "csv", "dot")
            if operation == "lineage"
            else ("text", "json") if operation == "why" else ("text", "json", "csv")
        ),
        export=export,
    )
    if operation == "integrity":
        parser.add_argument("--registry-snapshot", type=_snapshot)
        parser.add_argument("--impact-from-id", action="append", type=_id, default=[])
    else:
        _selection(parser, required=operation in ("lineage", "impact"))
    if operation == "diff":
        parser.add_argument(
            "--resolution", choices=("dataset", "record", "value"), default="dataset"
        )
    if operation == "lineage":
        _graph(parser)
    if operation in ("why", "incident"):
        _incidents(parser)


COMMANDS = ("scan", "diff", "lineage", "why", "report", "export")


def build_parser(
    *, enabled_commands: tuple[str, ...] = COMMANDS
) -> argparse.ArgumentParser:
    if len(set(enabled_commands)) != len(enabled_commands) or any(
        name not in COMMANDS for name in enabled_commands
    ):
        raise ValueError("Enabled CLI commands must be unique published command names")
    parser = argparse.ArgumentParser(
        prog="pipewhy", description="Data integrity and lineage diagnostics."
    )
    parser.add_argument("--version", action="version", version=version("pipewhy"))
    commands = parser.add_subparsers(dest="command")
    if "scan" in enabled_commands:
        _scan_command(
            commands.add_parser(
                "scan",
                help="Capture one explicitly configured immutable source version",
            )
        )
    for operation in ("diff", "lineage", "why"):
        if operation in enabled_commands:
            _read_command(commands.add_parser(operation), operation)
    if "report" in enabled_commands:
        reports = commands.add_parser("report").add_subparsers(
            dest="report_family", required=True
        )
        _read_command(reports.add_parser("integrity"), "integrity")
    if "export" in enabled_commands:
        exports = commands.add_parser("export").add_subparsers(
            dest="export_family", required=True
        )
        for name, operation in (
            ("snapshot", "snapshot"),
            ("diff", "diff"),
            ("lineage", "lineage"),
            ("incidents", "incident"),
            ("impact", "impact"),
            ("report", "integrity"),
        ):
            _read_command(exports.add_parser(name), operation, export=True)
    return parser


def _scan_command(scan):
    scan.set_defaults(operation="scan")
    scan.add_argument("source")
    scan.add_argument("--config", type=_file, required=True)
    scan.add_argument("--source-version", type=_source_version, required=True)
    scan.add_argument("--snapshot-id", type=_snapshot)
    scan.add_argument("--scope", type=_id, default=0)
    scan.add_argument(
        "--profile", type=Profile, choices=tuple(Profile), default=Profile.STRICT
    )
    scan.add_argument("--mode", type=Mode, choices=tuple(Mode), default=Mode.MULTISET)
    scan.add_argument(
        "--backend",
        choices=("reference", "cpu", "cuda", "auto"),
        default="reference",
        help="auto keeps host inputs on the host; cuda copies inputs to the GPU",
    )
    scan.add_argument("--batch-size", type=_limit, default=1024)
    scan.add_argument("--retain", choices=("dataset", "value"), default="dataset")
    scan.add_argument("--parent", type=_snapshot)
    _output(scan, ("text", "json"))


def parse_command(
    arguments: list[str] | None = None, *, enabled_commands: tuple[str, ...] = COMMANDS
) -> argparse.Namespace:
    """Parse/validate the published grammar without executing or opening inputs."""
    parser = build_parser(enabled_commands=enabled_commands)
    options = parser.parse_args(arguments)
    if options.command is None:
        return options
    if options.format != "text" and any(
        value is not None
        for value in (options.ascii_only, options.width, options.max_output_bytes)
    ):
        parser.error("--ascii, --width and --max-output-bytes require text output")
    if options.format == "csv" and options.output is None and options.metadata is None:
        parser.error("CSV stdout requires an explicit --metadata companion")
    if options.format != "csv" and options.metadata is not None:
        parser.error("--metadata applies only to CSV output")
    options.ascii_only = False if options.ascii_only is None else options.ascii_only
    options.width = 100 if options.width is None else options.width
    options.max_output_bytes = (
        8388608 if options.max_output_bytes is None else options.max_output_bytes
    )
    options.selector = None
    for field in ("artifact_id", "artifact_name", "artifact_path"):
        value = getattr(options, field, None)
        if value is not None:
            try:
                options.selector = ArtifactSelector(
                    **{
                        {
                            "artifact_id": "artifact_id",
                            "artifact_name": "name",
                            "artifact_path": "path",
                        }[field]: value
                    }
                )
            except ValueError as error:
                parser.error(str(error))
    if getattr(options, "all_depths", False):
        options.depth = None
    if options.operation in ("why", "incident"):
        policy = (
            options.incident_window_ns is not None,
            options.incident_clock is not None,
        )
        if policy[0] != policy[1] or (
            not options.registry_snapshot and not all(policy)
        ):
            parser.error(
                "New incident registries require --incident-window-ns and --incident-clock together"
            )
        if options.incident_clock == "":
            parser.error("Incident clock identity cannot be empty")
        if options.incident_clock is not None:
            try:
                options.incident_clock.encode("utf-8")
            except UnicodeError:
                parser.error("Incident clock identity must be valid UTF8 text")
    return options
