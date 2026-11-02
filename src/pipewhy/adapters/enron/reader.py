"""Bounded Parquet-to-C2 conversion for the versioned Enron source schema."""

from array import array
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from hashlib import sha256

from pipewhy.adapters.enron.cache import PinnedSource, verified_file
from pipewhy.normalize.batches import RecordBatch, validate_batch_limits
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots.manifest import canonical_json

FIELD_NAMES = (
    "message_id",
    "subject",
    "from",
    "to",
    "cc",
    "bcc",
    "date",
    "body",
    "file_name",
)
SCHEMA_DESCRIPTOR = (
    b"pipewhy.enron-record.v1\0corbt/enron-emails/default/train\0"
    b"0:message_id:string?;1:subject:string?;2:from:string?;"
    b"3:to:ordered-nullable-string-list-as-json?;"
    b"4:cc:ordered-nullable-string-list-as-json?;"
    b"5:bcc:ordered-nullable-string-list-as-json?;"
    b"6:date:timestamp-us-UTC?;7:body:string?;8:file_name:string?"
)
RECORD_SCHEMA_ID = sha256(SCHEMA_DESCRIPTOR).hexdigest()
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class EnronReadError(ValueError):
    def __init__(self, reason: str, records_seen: int):
        self.reason = reason
        self.records_seen = records_seen
        super().__init__(
            f"{reason}; Enron records processed before failure: {records_seen}"
        )


def _arrow():
    try:
        import pyarrow
        import pyarrow.parquet

        return pyarrow, pyarrow.parquet
    except ModuleNotFoundError as error:
        if error.name != "pyarrow":
            raise
        raise RuntimeError(
            "Enron Parquet reading requires the pipewhy[enron] extra"
        ) from error


def _validate_schema(schema, arrow) -> None:
    expected_types = (
        arrow.string(),
        arrow.string(),
        arrow.string(),
        arrow.list_(arrow.field("element", arrow.string(), nullable=True)),
        arrow.list_(arrow.field("element", arrow.string(), nullable=True)),
        arrow.list_(arrow.field("element", arrow.string(), nullable=True)),
        arrow.timestamp("us", tz="UTC"),
        arrow.string(),
        arrow.string(),
    )
    expected = arrow.schema(
        [
            arrow.field(name, kind, nullable=True)
            for name, kind in zip(FIELD_NAMES, expected_types, strict=True)
        ]
    )
    if not schema.equals(expected, check_metadata=False):
        raise ValueError("UNSUPPORTED_ENRON_ARROW_SCHEMA")


def _convert(index: int, value):
    if value is None:
        return None
    if index in (3, 4, 5):
        if type(value) is not list or any(
            item is not None and type(item) is not str for item in value
        ):
            raise TypeError("INVALID_ENRON_RECIPIENT_LIST")
        return canonical_json(value).decode("utf-8")
    if index == 6:
        if type(value) is not int:
            raise TypeError("INVALID_ENRON_TIMESTAMP")
        return _EPOCH + timedelta(microseconds=value)
    if type(value) is not str:
        raise TypeError("INVALID_ENRON_TEXT")
    return value


def _failure_reason(error: OSError | ValueError | TypeError | OverflowError) -> str:
    if isinstance(error, PermissionError):
        return "ENRON_PERMISSION_DENIED"
    if isinstance(error, FileNotFoundError):
        return "ENRON_SOURCE_UNAVAILABLE"
    if isinstance(error, OverflowError):
        return "ENRON_VALUE_OVERFLOW"
    message = str(error)
    if message.startswith("Enron shard "):
        return "ENRON_SOURCE_INTEGRITY_FAILED"
    if message in {
        "UNSUPPORTED_ENRON_ARROW_SCHEMA",
        "INVALID_ENRON_RECIPIENT_LIST",
        "INVALID_ENRON_TIMESTAMP",
        "INVALID_ENRON_TEXT",
        "ENRON_RECORD_COUNT_EXCEEDED",
        "ENRON_RECORD_COUNT_INCOMPLETE",
        "ENRON_SINGLE_RECORD_EXCEEDS_WORD_LIMIT",
        "ENRON_PARTITION_COUNT_MISMATCH",
    }:
        return message
    return "ENRON_PINNED_READ_FAILED"


def iter_record_batches(
    source: PinnedSource,
    *,
    profile: Profile | str = Profile.STRICT,
    batch_size: int = 128,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> Generator[RecordBatch]:
    """A complete iteration checks every shard and the full expected row count.

    Early consumer termination is a prefix read, never proof of dataset coverage.
    Both emitted C2 pools and Arrow row batches have explicit independent limits.
    """
    yield from _iter_selected(
        source,
        tuple(range(len(source.manifest.files))),
        source.manifest.expected_records,
        profile=profile,
        batch_size=batch_size,
        record_limit=record_limit,
        word_limit=word_limit,
    )


def iter_shard_batches(
    source: PinnedSource,
    index: int,
    expected_records: int,
    *,
    profile: Profile | str = Profile.STRICT,
    batch_size: int = 128,
    record_limit: int = 65536,
    word_limit: int = 1048576,
) -> Generator[RecordBatch]:
    """Read one explicitly planned partition, never a complete dataset observation."""
    if type(index) is not int or not 0 <= index < len(source.manifest.files):
        raise ValueError("Enron shard index is out of range")
    if type(expected_records) is not int or not 0 <= expected_records <= 2**64 - 1:
        raise ValueError("Enron partition count must be uint64")
    yield from _iter_selected(
        source,
        (index,),
        expected_records,
        profile=profile,
        batch_size=batch_size,
        record_limit=record_limit,
        word_limit=word_limit,
        partition=True,
    )


def _iter_selected(
    source: PinnedSource,
    indices: tuple[int, ...],
    expected_records: int,
    *,
    profile: Profile | str,
    batch_size: int,
    record_limit: int,
    word_limit: int,
    partition: bool = False,
) -> Generator[RecordBatch]:
    profile = Profile(profile)
    validate_batch_limits(record_limit, word_limit)
    if type(batch_size) is not int or not 1 <= batch_size <= 65536:
        raise ValueError("Enron Arrow batch_size must be from 1 through 65536")
    arrow, parquet = _arrow()
    words, offsets, lengths = array("Q"), array("Q"), array("Q")
    count = 0
    paths = source.paths
    try:
        for index in indices:
            path, expected = paths[index], source.manifest.files[index]
            with verified_file(path, expected) as handle:
                reader = parquet.ParquetFile(handle)
                _validate_schema(reader.schema_arrow, arrow)
                if partition and reader.metadata.num_rows != expected_records:
                    raise ValueError("ENRON_PARTITION_COUNT_MISMATCH")
                for batch in reader.iter_batches(
                    batch_size=batch_size, use_threads=False
                ):
                    columns = [
                        (
                            batch.column(index).cast(arrow.int64())
                            if index == 6
                            else batch.column(index)
                        ).to_pylist()
                        for index in range(len(FIELD_NAMES))
                    ]
                    for row in zip(*columns, strict=True):
                        if count >= expected_records:
                            raise ValueError("ENRON_RECORD_COUNT_EXCEEDED")
                        encoded = encode_record(
                            (
                                (index, _convert(index, value))
                                for index, value in enumerate(row)
                            ),
                            profile=profile,
                        )
                        if len(encoded.words) > word_limit:
                            raise ValueError("ENRON_SINGLE_RECORD_EXCEEDS_WORD_LIMIT")
                        if offsets and (
                            len(offsets) == record_limit
                            or len(words) + len(encoded.words) > word_limit
                        ):
                            yield RecordBatch(profile.identity, words, offsets, lengths)
                            words, offsets, lengths = array("Q"), array("Q"), array("Q")
                        offsets.append(len(words))
                        lengths.append(len(encoded.words))
                        words.extend(encoded.words)
                        count += 1
        if count != expected_records:
            raise ValueError("ENRON_RECORD_COUNT_INCOMPLETE")
        if offsets:
            yield RecordBatch(profile.identity, words, offsets, lengths)
    except (OSError, ValueError, TypeError, OverflowError) as error:
        raise EnronReadError(_failure_reason(error), count) from error
