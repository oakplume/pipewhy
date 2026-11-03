from dataclasses import replace
from hashlib import sha256

import pytest

from pipewhy.formats import (
    JsonlField,
    JsonlLimits,
    JsonlReadError,
    JsonlSchema,
    iter_jsonl_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.records import encode_record


def test_input_order_and_records_do_not_depend_on_batch_size(tmp_path):
    path = tmp_path / "records.jsonl"
    data = b'{"v":3}\n{"v":1}\n{"v":2}\n'
    path.write_bytes(data)
    schema = JsonlSchema((JsonlField(6, "v", "int64"),))
    limits = JsonlLimits(4096, 1024, 256, 8, 3, 1024, 100, 32, 100)

    def read(size):
        batches = iter_jsonl_batches(
            path,
            sha256_hex=sha256(data).hexdigest(),
            schema=schema,
            limits=replace(limits, batch_records=size),
        )
        result = []
        for batch in batches:
            words, offsets, lengths = batch_views(
                batch.words, batch.offsets, batch.lengths
            )
            result.extend(
                tuple(words[offset : offset + length])
                for offset, length in zip(offsets, lengths, strict=True)
            )
        return result

    expected = [tuple(encode_record([(6, value)]).words) for value in (3, 1, 2)]
    assert read(1) == read(2) == read(3) == expected


@pytest.mark.parametrize(
    "bad",
    [
        b'{"v":01}\n',
        b'{"v":+1}\n',
        b'{"v":Infinity}\n',
        b'{"v":1,}\n',
        b'{"v":1} trailing\n',
        b'{"v":1}\n \n',
        b'{"v":' + b"[" * 5000 + b"0" + b"]" * 5000 + b"}\n",
    ],
)
def test_invalid_or_deeply_nested_input_fails_without_partial_success(tmp_path, bad):
    path = tmp_path / "records.jsonl"
    path.write_bytes(bad)
    schema = JsonlSchema((JsonlField(0, "v", "int64"),))
    limits = JsonlLimits(20000, 20000, 256, 8, 1, 1024, 100, 32, 100)
    with pytest.raises(JsonlReadError) as error:
        list(
            iter_jsonl_batches(
                path, sha256_hex=sha256(bad).hexdigest(), schema=schema, limits=limits
            )
        )
    assert error.value.reason in {
        "JSONL_MALFORMED_INPUT",
        "JSONL_NESTED_UNSUPPORTED",
        "JSONL_INVALID_VALUE",
    }
    assert "trailing" not in str(error.value)
