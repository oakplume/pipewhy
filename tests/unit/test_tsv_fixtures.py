from hashlib import sha256
from pathlib import Path

import pytest

from pipewhy.formats import CsvField, CsvLimits, TsvSchema, iter_tsv_batches
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


@pytest.mark.parametrize("profile", list(Profile))
def test_hand_authored_tsv_matches_independent_values(profile):
    path = Path(__file__).parents[1] / "fixtures" / "tsv" / "quoted.tsv"
    content = path.read_bytes()
    schema = TsvSchema(
        (
            CsvField(0, "id", "int64"),
            CsvField(1, "label", "text", True, ("NULL",)),
            CsvField(2, "note", "text"),
        )
    )
    batches = list(
        iter_tsv_batches(
            path,
            sha256_hex=sha256(content).hexdigest(),
            schema=schema,
            limits=CsvLimits(4096, 1024, 256, 8, 2, 1024, 10),
            profile=profile,
        )
    )
    actual = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        actual.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    values = [
        [(0, 1), (1, "alpha\tbeta"), (2, "line one\r\nline two")],
        [(0, -2), (1, None), (2, 'say "hello"')],
        [(0, 3), (1, ""), (2, "café")],
    ]
    assert actual == [
        tuple(encode_record(row, profile=profile).words) for row in values
    ]
