from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO

import pytest

from pipewhy.formats import (
    CsvField,
    CsvLimits,
    CsvSchema,
    JsonDocumentLimits,
    JsonDocumentSchema,
    JsonField,
    JsonlField,
    JsonlLimits,
    JsonlSchema,
    iter_csv_batches,
    iter_json_document_batches,
    iter_jsonl_batches,
)
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def decoded(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_same_typed_records_across_formats_and_verified_input_sources(
    tmp_path, profile
):
    csv_data = "name,count\ncafé,3\ne\u0301,4\n".encode()
    jsonl_data = '{"count":3,"name":"café"}\n{"name":"e\u0301","count":4}\n'.encode()
    json_data = '[{"count":3,"name":"café"},{"name":"e\u0301","count":4}]'.encode()
    csv_schema = CsvSchema((CsvField(0, "name", "text"), CsvField(1, "count", "int64")))
    jsonl_schema = JsonlSchema(
        (JsonlField(0, "name", "text"), JsonlField(1, "count", "int64"))
    )
    json_schema = JsonDocumentSchema(
        (JsonField(0, "name", "text"), JsonField(1, "count", "int64")), "array"
    )
    csv_limits = CsvLimits(4096, 1024, 256, 8, 1, 1024, 100)
    jsonl_limits = JsonlLimits(4096, 1024, 256, 8, 1, 1024, 100, 32, 100)
    json_limits = JsonDocumentLimits(4096, 4096, 256, 8, 1, 1024, 100, 32, 100)
    csv_path, jsonl_path = tmp_path / "rows.csv", tmp_path / "rows.jsonl"
    csv_path.write_bytes(csv_data)
    jsonl_path.write_bytes(jsonl_data)
    json_path = tmp_path / "rows.json"
    json_path.write_bytes(json_data)

    def source(data):
        @contextmanager
        def open_checked(digest, limit):
            assert len(data) <= limit and sha256(data).hexdigest() == digest
            with BytesIO(data) as stream:
                yield stream
                assert sha256(data).hexdigest() == digest

        return open_checked

    csv_digest, jsonl_digest = (
        sha256(csv_data).hexdigest(),
        sha256(jsonl_data).hexdigest(),
    )
    csv_file = decoded(
        iter_csv_batches(
            csv_path,
            sha256_hex=csv_digest,
            schema=csv_schema,
            limits=csv_limits,
            profile=profile,
        )
    )
    csv_memory = decoded(
        iter_csv_batches(
            source(csv_data),
            sha256_hex=csv_digest,
            schema=csv_schema,
            limits=csv_limits,
            profile=profile,
        )
    )
    jsonl_file = decoded(
        iter_jsonl_batches(
            jsonl_path,
            sha256_hex=jsonl_digest,
            schema=jsonl_schema,
            limits=jsonl_limits,
            profile=profile,
        )
    )
    jsonl_memory = decoded(
        iter_jsonl_batches(
            source(jsonl_data),
            sha256_hex=jsonl_digest,
            schema=jsonl_schema,
            limits=jsonl_limits,
            profile=profile,
        )
    )
    json_digest = sha256(json_data).hexdigest()
    json_file = decoded(
        iter_json_document_batches(
            json_path,
            sha256_hex=json_digest,
            schema=json_schema,
            limits=json_limits,
            profile=profile,
        )
    )
    json_memory = decoded(
        iter_json_document_batches(
            source(json_data),
            sha256_hex=json_digest,
            schema=json_schema,
            limits=json_limits,
            profile=profile,
        )
    )
    expected = [
        tuple(encode_record([(0, name), (1, count)], profile=profile).words)
        for name, count in (("café", 3), ("e\u0301", 4))
    ]
    assert (
        csv_file
        == csv_memory
        == jsonl_file
        == jsonl_memory
        == json_file
        == json_memory
        == expected
    )
