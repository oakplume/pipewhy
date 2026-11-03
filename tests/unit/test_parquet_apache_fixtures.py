import csv
from hashlib import sha256
from io import BytesIO
from pathlib import Path

import pytest

from pipewhy.formats._parquet_decode import ParquetDecodeError, decode_in_worker
from pipewhy.formats.parquet_schema import ParquetField, ParquetLimits, ParquetSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

FIXTURES = Path(__file__).parents[1] / "fixtures" / "parquet-apache"
DIGESTS = {
    "delta_encoding_optional_column.parquet": "71f8f00b00ecc132a1cc5d534acca900d02d0fe4ba3525607b03b2bd06a56f1a",
    "delta_encoding_optional_column_expect.csv": "41574273fc0b120d364be6b8f934895237e47088bd40b5700e465ab9ca86b676",
    "rle-dict-snappy-checksum.parquet": "bb9de5fd817da4c403992ce2ee2c9dc93d4444f936e1a64722c65dd98d208578",
    "rle-dict-uncompressed-corrupt-checksum.parquet": "b96f9198a18ec7a389f989c7d2a170ddad74a664ddd4e009a240f21c83cceddf",
}


def read_checked(name):
    content = (FIXTURES / name).read_bytes()
    assert sha256(content).hexdigest() == DIGESTS[name]
    return content


def unpack(batches):
    rows = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        rows.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return rows


@pytest.mark.parametrize("profile", list(Profile))
def test_parquet_mr_rows_match_independent_expected_values(profile):
    csv_data = read_checked("delta_encoding_optional_column_expect.csv").decode("utf-8")
    assert '""' not in csv_data
    reader = csv.reader(csv_data.splitlines())
    names = [name.strip() for name in next(reader)]
    expected = [
        [
            None if value == "" else int(value) if index < 9 else value
            for index, value in enumerate(row)
        ]
        for row in reader
    ]
    assert len(expected) == 100 and len(names) == 17
    schema = ParquetSchema(
        tuple(
            ParquetField(index, name, "int64" if index < 9 else "text", True)
            for index, name in enumerate(names)
        )
    )
    limits = ParquetLimits(100000, 90000, 10000, 10000, 1000, 32, 10, 7, 20000, 100)
    actual = unpack(
        decode_in_worker(
            BytesIO(read_checked("delta_encoding_optional_column.parquet")),
            schema=schema,
            limits=limits,
            profile=profile,
        )
    )
    assert actual == [
        tuple(encode_record(enumerate(row), profile=profile).words) for row in expected
    ]


def test_page_checksums_accept_valid_and_reject_corrupted_files():
    schema = ParquetSchema((ParquetField(1, "long_field", "int64"),))
    limits = ParquetLimits(10000, 9000, 10000, 10000, 10000, 8, 10, 100, 100000, 2000)
    valid = BytesIO(read_checked("rle-dict-snappy-checksum.parquet"))
    assert len(unpack(decode_in_worker(valid, schema=schema, limits=limits))) == 1000
    corrupt = BytesIO(read_checked("rle-dict-uncompressed-corrupt-checksum.parquet"))
    with pytest.raises(ParquetDecodeError, match="PARQUET_INPUT_INVALID"):
        list(decode_in_worker(corrupt, schema=schema, limits=limits))
