from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from typing import cast
import gzip
import json

import pyarrow as pa
import pyarrow.orc as orc
import pytest

from pipewhy.formats._orc_decode import OrcDecodeError, decode_in_worker
from pipewhy.formats.orc_schema import OrcField, OrcLimits, OrcSchema
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def limits():
    return OrcLimits(
        50000, 5000, 5000, 262144, 7000, 10, 1024, 10, 255, 1000, 100000, 7000
    )


def unpack(batches):
    records = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        records.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    return records


@pytest.mark.parametrize("profile", list(Profile))
def test_apache_java_fixture_has_independently_expected_values(profile):
    folder = Path(__file__).parents[1] / "fixtures" / "orc-apache"
    path = folder / "TestStringDictionary.testRowIndex.orc"
    expected_path = folder / "TestStringDictionary.testRowIndex.jsn.gz"
    assert (
        sha256(path.read_bytes()).hexdigest()
        == "4e33cca24df5751770252cb24a2545b1aad6f41d3d26478806add8253c0bc812"
    )
    assert (
        sha256(expected_path.read_bytes()).hexdigest()
        == "70a7c569e153522c7e81e682c9b8abd90590da58af4374c22d4399b3a4084216"
    )
    schema = OrcSchema((OrcField(1, "str", "text"),))
    budget = replace(
        limits(), source_bytes=100000, stripe_records=40000, max_records=40000
    )
    with path.open("rb") as source:
        rows = unpack(
            decode_in_worker(source, schema=schema, limits=budget, profile=profile)
        )
    with gzip.open(expected_path, "rt", encoding="utf-8") as source:
        expected = [
            tuple(encode_record([(1, json.loads(line)["str"])], profile=profile).words)
            for line in source
        ]
    assert len(rows) == 32768
    assert rows == expected


def test_varchar_is_not_silently_treated_as_string():
    path = (
        Path(__file__).parents[1]
        / "fixtures"
        / "orc-apache"
        / "orc_index_int_string.orc"
    )
    schema = OrcSchema((OrcField(1, "_col1", "text"),))
    with (
        path.open("rb") as source,
        pytest.raises(OrcDecodeError, match="ORC_SCHEMA_MISMATCH"),
    ):
        list(decode_in_worker(source, schema=schema, limits=limits()))


@pytest.mark.parametrize("compression", ["uncompressed", "zlib"])
def test_round_trip_types_null_policy_and_limits(tmp_path, compression):
    path = tmp_path / "sample.orc"
    table = pa.table(
        {
            "id": pa.array([1, -2, None], type=pa.int64()),
            "label": pa.array(["a", "b", None], type=pa.string()),
        }
    )
    orc.write_table(table, path, compression=compression)
    schema = OrcSchema(
        (OrcField(1, "id", "int64", True), OrcField(2, "label", "text", True))
    )
    with path.open("rb") as f:
        actual = unpack(decode_in_worker(f, schema=schema, limits=limits()))
    expected = [
        tuple(encode_record(row).words)
        for row in ([(1, 1), (2, "a")], [(1, -2), (2, "b")], [(1, None), (2, None)])
    ]
    assert actual == expected
    required = OrcSchema(
        (OrcField(1, "id", "int64"), OrcField(2, "label", "text", True))
    )
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_UNEXPECTED_NULL"),
    ):
        list(decode_in_worker(f, schema=required, limits=limits()))
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_STRIPE_RECORD_LIMIT"),
    ):
        list(
            decode_in_worker(
                f, schema=schema, limits=replace(limits(), stripe_records=2)
            )
        )


def test_decode_rejects_configuration_and_invalid_metadata(tmp_path):
    from io import BytesIO

    schema = OrcSchema((OrcField(1, "name", "text"),))
    with pytest.raises(TypeError):
        list(decode_in_worker(BytesIO(), schema=schema, limits=cast(OrcLimits, None)))
    with pytest.raises(ValueError, match="field-count"):
        list(
            decode_in_worker(
                BytesIO(),
                schema=OrcSchema((OrcField(1, "a", "text"), OrcField(2, "b", "text"))),
                limits=replace(limits(), field_count=1),
            )
        )
    with pytest.raises(OrcDecodeError, match="ORC_INVALID_METADATA"):
        list(decode_in_worker(BytesIO(b"not orc"), schema=schema, limits=limits()))


def test_decode_reports_missing_dependency(tmp_path, monkeypatch):
    import builtins

    path = tmp_path / "sample.orc"
    orc.write_table(pa.table({"name": ["abc"]}), path, compression="uncompressed")
    real_import = builtins.__import__

    def fail_arrow(name, *args, **kwargs):
        if name == "pyarrow":
            raise ImportError("missing")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fail_arrow)
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_CAPABILITY_UNAVAILABLE"),
    ):
        list(
            decode_in_worker(
                f, schema=OrcSchema((OrcField(1, "name", "text"),)), limits=limits()
            )
        )


def test_schema_and_record_limits_fail_with_no_complete_result(tmp_path):
    path = tmp_path / "sample.orc"
    orc.write_table(
        pa.table(
            {"number": pa.array([1, 2], type=pa.int64()), "name": ["alpha", "beta"]}
        ),
        path,
        compression="uncompressed",
    )
    schema = OrcSchema((OrcField(1, "number", "int64"), OrcField(2, "name", "text")))
    cases = [
        (OrcSchema((OrcField(1, "absent", "text"),)), limits(), "ORC_MISSING_FIELD"),
        (OrcSchema((OrcField(1, "number", "text"),)), limits(), "ORC_SCHEMA_MISMATCH"),
        (schema, replace(limits(), max_records=1), "ORC_RECORD_COUNT_LIMIT"),
        (schema, replace(limits(), field_bytes=2), "ORC_FIELD_LIMIT"),
        (schema, replace(limits(), batch_words=1), "ORC_RECORD_WORD_LIMIT"),
    ]
    for selected, bounds, reason in cases:
        with (
            path.open("rb") as f,
            pytest.raises((OrcDecodeError, ValueError), match=reason),
        ):
            list(decode_in_worker(f, schema=selected, limits=bounds))


def test_nested_and_excessive_file_columns_are_rejected(tmp_path):
    path = tmp_path / "nested.orc"
    orc.write_table(
        pa.table({"nested": pa.array([[1], [2]])}), path, compression="uncompressed"
    )
    schema = OrcSchema((OrcField(1, "nested", "text"),))
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_SCHEMA_MISMATCH"),
    ):
        list(decode_in_worker(f, schema=schema, limits=limits()))
    orc.write_table(
        pa.table({"a": ["x"], "b": ["y"]}), path, compression="uncompressed"
    )
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_INVALID_SCHEMA"),
    ):
        list(
            decode_in_worker(
                f,
                schema=OrcSchema((OrcField(1, "a", "text"),)),
                limits=replace(limits(), field_count=1),
            )
        )


def test_corrupt_decoder_output_is_not_accepted(tmp_path, monkeypatch):
    path = tmp_path / "data.orc"
    orc.write_table(pa.table({"name": ["a", "b"]}), path, compression="uncompressed")
    schema = OrcSchema((OrcField(1, "name", "text"),))
    original = orc.ORCFile

    class Inconsistent:
        def __init__(self, source):
            self.original = original(source)
            self.schema = self.original.schema
            self.nstripes = self.original.nstripes
            self.nrows = 1

        def read_stripe(self, index, columns):
            return self.original.read_stripe(index, columns=columns)

    monkeypatch.setattr(orc, "ORCFile", Inconsistent)
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_RECORD_COUNT_LIMIT"),
    ):
        list(
            decode_in_worker(f, schema=schema, limits=replace(limits(), max_records=1))
        )
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_RECORD_COUNT_MISMATCH"),
    ):
        list(decode_in_worker(f, schema=schema, limits=limits()))

    class WrongProjection(Inconsistent):
        def read_stripe(self, index, columns):
            return pa.record_batch([pa.array(["a"])], names=["wrong"])

    monkeypatch.setattr(orc, "ORCFile", WrongProjection)
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_SCHEMA_MISMATCH"),
    ):
        list(decode_in_worker(f, schema=schema, limits=limits()))

    def invalid(source):
        raise pa.ArrowInvalid("private payload")

    monkeypatch.setattr(orc, "ORCFile", invalid)
    with (
        path.open("rb") as f,
        pytest.raises(OrcDecodeError, match="ORC_INPUT_INVALID") as error,
    ):
        list(decode_in_worker(f, schema=schema, limits=limits()))
    assert "private payload" not in str(error.value)


def test_empty_orc_has_no_record_batches(tmp_path):
    path = tmp_path / "empty.orc"
    orc.write_table(
        pa.table({"name": pa.array([], type=pa.string())}),
        path,
        compression="uncompressed",
    )
    with path.open("rb") as f:
        assert (
            list(
                decode_in_worker(
                    f, schema=OrcSchema((OrcField(1, "name", "text"),)), limits=limits()
                )
            )
            == []
        )


def test_projected_fields_keep_their_declared_identities(tmp_path):
    path = tmp_path / "reordered.orc"
    orc.write_table(
        pa.table({"a": ["first"], "b": ["second"]}), path, compression="uncompressed"
    )
    schema = OrcSchema((OrcField(9, "b", "text"), OrcField(2, "a", "text")))
    with path.open("rb") as f:
        rows = unpack(decode_in_worker(f, schema=schema, limits=limits()))
    assert rows == [tuple(encode_record([(9, "second"), (2, "first")]).words)]
