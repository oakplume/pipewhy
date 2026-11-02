"""Installed command entry point."""

import sys

from pipewhy.cli.capture import scan_source
from pipewhy.cli.config import load_configuration
from pipewhy.cli.output import emit_output, output_path
from pipewhy.cli.parser import build_parser, parse_command
from pipewhy.cli.read import run_read
from pipewhy.cli.why import run_why
from pipewhy.cli.export import run_export
from pipewhy.export import json_receipt, text_receipt
from pipewhy.export.labels import safe_text
from pipewhy.snapshots import LocalSnapshotStore

ENABLED_COMMANDS = ("scan", "diff", "lineage", "why", "report", "export")


def main(arguments: list[str] | None = None) -> int:
    options = parse_command(arguments, enabled_commands=ENABLED_COMMANDS)
    if options.command is None:
        build_parser(enabled_commands=ENABLED_COMMANDS).print_help()
        return 0
    try:
        if options.command == "export":
            return run_export(options)
        if options.operation == "why":
            return run_why(options)
        if options.operation != "scan":
            return run_read(options)
        config = load_configuration(options.config)
        if options.source not in config.sources:
            raise ValueError("Source name is not present in the selected configuration")
        source = config.sources[options.source]
        destination = output_path(
            options.output,
            overwrite=options.overwrite,
            protected=(options.config, config.store, source.path),
        )
        captured = scan_source(
            source,
            LocalSnapshotStore(config.store),
            options.source_version,
            snapshot_id=options.snapshot_id,
            scope=options.scope,
            profile=options.profile,
            mode=options.mode,
            backend=options.backend,
            batch_size=options.batch_size,
            retain=options.retain,
            parent_id=options.parent,
        )
        receipt = (
            json_receipt(captured.metadata)
            if options.format == "json"
            else text_receipt(
                captured.metadata,
                width=options.width,
                ascii_only=options.ascii_only,
                max_bytes=options.max_output_bytes,
            )
        )
        emit_output(receipt, destination, overwrite=options.overwrite)
        return 0 if captured.metadata.coverage == "COMPLETE" else 4
    except (
        OSError,
        ValueError,
        RuntimeError,
        ImportError,
        TypeError,
        KeyError,
        ArithmeticError,
    ) as error:
        print("pipewhy: " + safe_text(str(error)), file=sys.stderr)
        return 3
