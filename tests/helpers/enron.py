"""Synthetic Enron records; no public-corpus message text is stored in tests."""

from datetime import UTC, datetime
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq

from pipewhy.adapters.enron import PinnedSource, SourceFile, SourceManifest, reader

SCHEMA = pa.schema(
    [
        pa.field(
            name,
            (
                pa.list_(pa.field("element", pa.string()))
                if name in ("to", "cc", "bcc")
                else pa.timestamp("us", tz="UTC") if name == "date" else pa.string()
            ),
        )
        for name in reader.FIELD_NAMES
    ]
)
ROW = {
    "message_id": "synthetic-message",
    "subject": "e\u0301 synthetic subject",
    "from": "sender@example.invalid",
    "to": ["β@example.invalid", "", None, "β@example.invalid"],
    "cc": [],
    "bcc": None,
    "date": datetime(2001, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
    "body": "Synthetic body\n\u0000preserved",
    "file_name": "synthetic/001",
}
EXPECTED_VALUES = (
    "synthetic-message",
    "e\u0301 synthetic subject",
    "sender@example.invalid",
    '["β@example.invalid","",null,"β@example.invalid"]',
    "[]",
    None,
    datetime(2001, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
    "Synthetic body\n\u0000preserved",
    "synthetic/001",
)


def source_fixture(
    tmp_path, rows, *, schema=SCHEMA, shard_sizes=None, expected=None, revision="a" * 40
):
    shard_sizes = shard_sizes or (len(rows),)
    files = []
    cursor = 0
    for index, size in enumerate(shard_sizes):
        path = tmp_path / f"train-{index:05d}-of-{len(shard_sizes):05d}.parquet"
        pq.write_table(
            pa.Table.from_pylist(rows[cursor : cursor + size], schema=schema), path
        )
        payload = path.read_bytes()
        files.append(
            SourceFile("data/" + path.name, len(payload), sha256(payload).hexdigest())
        )
        cursor += size
    return PinnedSource(
        tmp_path,
        SourceManifest(
            revision, len(rows) if expected is None else expected, tuple(files)
        ),
    )
