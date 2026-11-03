"""Read tab-separated records through the shared delimited-text reader."""

from collections.abc import Generator
from pathlib import Path

from pipewhy.formats.csv_reader import CsvReadError, _iter_delimited_batches
from pipewhy.formats.csv_schema import CsvLimits
from pipewhy.formats.source import SourceOpener
from pipewhy.formats.tsv_schema import TsvSchema
from pipewhy.normalize.batches import RecordBatch
from pipewhy.normalize.profiles import Profile


class TsvReadError(ValueError):
    def __init__(self, reason: str, records_seen: int, field_id: int | None = None):
        self.reason = reason
        self.records_seen = records_seen
        self.field_id = field_id
        super().__init__(
            f"{reason}; records_seen={records_seen}"
            + (f"; field_id={field_id}" if field_id is not None else "")
        )


def iter_tsv_batches(
    path: Path | SourceOpener,
    *,
    sha256_hex: str,
    schema: TsvSchema,
    limits: CsvLimits,
    profile: Profile | str = Profile.STRICT,
) -> Generator[RecordBatch]:
    if type(schema) is not TsvSchema:
        raise TypeError("TSV reader requires a TsvSchema and CsvLimits")
    try:
        yield from _iter_delimited_batches(
            path, sha256_hex=sha256_hex, schema=schema, limits=limits, profile=profile
        )
    except CsvReadError as error:
        raise TsvReadError(
            error.reason.replace("CSV_", "TSV_", 1), error.records_seen, error.field_id
        ) from None
