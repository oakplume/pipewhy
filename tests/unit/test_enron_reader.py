from array import array
import builtins
from hashlib import sha256

import pyarrow as pa
import pytest

from pipewhy.adapters.enron import PinnedSource, SourceFile, SourceManifest
from pipewhy.adapters.enron import reader
from pipewhy.adapters.enron.reader import EnronReadError, iter_record_batches
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record

from tests.helpers.enron import SCHEMA, ROW, EXPECTED_VALUES, source_fixture


def frames(batches):
    result = []
    for batch in batches:
        pool, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        for offset, length in zip(offsets, lengths, strict=True):
            result.append(array("Q", pool[offset : offset + length]))
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_exact_field_mapping_against_reference(tmp_path, profile):
    source = source_fixture(tmp_path, [ROW])
    batches = list(iter_record_batches(source, profile=profile))
    assert len(batches) == 1
    assert batches[0].profile_id == profile.identity
    assert frames(batches) == [
        encode_record(enumerate(EXPECTED_VALUES), profile=profile).words
    ]
    assert sha256(reader.SCHEMA_DESCRIPTOR).hexdigest() == reader.RECORD_SCHEMA_ID


def test_null_fields_stay_null(tmp_path):
    source = source_fixture(tmp_path, [{name: None for name in reader.FIELD_NAMES}])
    assert frames(iter_record_batches(source)) == [
        encode_record(enumerate([None] * 9)).words
    ]


@pytest.mark.parametrize(
    "batch_size,record_limit,word_factor",
    [(1, 2, 100), (3, 2, 100), (7, 100, 2), (1, 1, 1)],
)
def test_partition_and_buffer_bounds_preserve_duplicates(
    tmp_path, batch_size, record_limit, word_factor
):
    expected = encode_record(enumerate(EXPECTED_VALUES)).words
    source = source_fixture(tmp_path, [ROW] * 7, shard_sizes=(2, 0, 5))
    word_limit = len(expected) * word_factor
    batches = list(
        iter_record_batches(
            source,
            batch_size=batch_size,
            record_limit=record_limit,
            word_limit=word_limit,
        )
    )
    assert frames(batches) == [expected] * 7
    assert all(
        len(memoryview(batch.offsets)) <= record_limit
        and len(memoryview(batch.words)) <= word_limit
        for batch in batches
    )


def test_single_large_record_fails_without_truncation(tmp_path):
    source = source_fixture(tmp_path, [ROW])
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source, word_limit=3))
    assert caught.value.records_seen == 0
    assert "WORD_LIMIT" in str(caught.value.__cause__)


@pytest.mark.parametrize("expected,seen", [(1, 1), (3, 2)])
def test_declared_row_count_is_enforced(tmp_path, expected, seen):
    source = source_fixture(tmp_path, [ROW] * 2, expected=expected)
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source, record_limit=1))
    assert caught.value.records_seen == seen
    assert "RECORD_COUNT" in str(caught.value.__cause__)


@pytest.mark.parametrize(
    "schema",
    [
        SCHEMA.remove(8),
        SCHEMA.append(pa.field("extra", pa.string())),
        SCHEMA.set(6, pa.field("date", pa.timestamp("ms", tz="UTC"))),
        SCHEMA.set(6, pa.field("date", pa.timestamp("us"))),
        SCHEMA.set(3, pa.field("to", pa.list_(pa.int64()))),
        SCHEMA.set(0, pa.field("message_id", pa.string(), nullable=False)),
    ],
)
def test_unsupported_arrow_schema_fails_before_rows(tmp_path, schema):
    source = source_fixture(tmp_path, [], schema=schema, expected=1)
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source))
    assert caught.value.records_seen == 0
    assert "SCHEMA" in str(caught.value.__cause__)


@pytest.mark.parametrize(
    "changes",
    [
        {"batch_size": 0},
        {"batch_size": True},
        {"batch_size": 65537},
        {"record_limit": 0},
        {"word_limit": True},
        {"profile": "unsupported"},
    ],
)
def test_invalid_read_configuration(tmp_path, changes):
    source = source_fixture(tmp_path, [ROW])
    with pytest.raises(ValueError):
        list(iter_record_batches(source, **changes))


def test_missing_optional_reader_is_actionable(monkeypatch, tmp_path):
    source = source_fixture(tmp_path, [ROW])
    original_import = builtins.__import__

    def unavailable(name, *args, **kwargs):
        if name.startswith("pyarrow"):
            raise ModuleNotFoundError("no pyarrow", name="pyarrow")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", unavailable)
    with pytest.raises(RuntimeError, match=r"pipewhy\[enron\]"):
        list(iter_record_batches(source))


def test_missing_transitive_reader_module_is_not_mislabeled(monkeypatch):
    original_import = builtins.__import__

    def unavailable(name, *args, **kwargs):
        if name.startswith("pyarrow"):
            raise ModuleNotFoundError(
                "broken installation", name="other_arrow_requirement"
            )
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", unavailable)
    with pytest.raises(ModuleNotFoundError, match="broken installation"):
        reader._arrow()


def test_cache_mutation_during_stream_is_detected(tmp_path):
    source = source_fixture(tmp_path, [ROW] * 4)
    batches = iter_record_batches(source, record_limit=1)
    next(batches)
    path = source.paths[0]
    with path.open("r+b") as output:
        output.write(b"FAIL")
    with pytest.raises(EnronReadError) as caught:
        list(batches)
    assert caught.value.reason == "ENRON_SOURCE_INTEGRITY_FAILED"
    assert caught.value.records_seen > 0


def test_missing_shard_does_not_yield_empty_complete_result(tmp_path):
    source = source_fixture(tmp_path, [ROW])
    source.paths[0].unlink()
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source))
    assert caught.value.records_seen == 0
    assert isinstance(caught.value.__cause__, FileNotFoundError)


@pytest.mark.parametrize(
    "index,value", [(3, "address"), (4, [1]), (6, True), (0, 1), (6, 2**63 - 1)]
)
def test_conversion_errors_are_explicit(index, value):
    with pytest.raises((TypeError, OverflowError)):
        reader._convert(index, value)


def test_invalid_parquet_is_not_empty_success(tmp_path):
    path = tmp_path / "train-00000-of-00001.parquet"
    path.write_bytes(b"synthetic invalid parquet")
    item = SourceFile(
        "data/" + path.name, path.stat().st_size, sha256(path.read_bytes()).hexdigest()
    )
    source = PinnedSource(tmp_path, SourceManifest("a" * 40, 1, (item,)))
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source))
    assert caught.value.records_seen == 0


@pytest.mark.parametrize(
    "error,reason",
    [
        (PermissionError("denied"), "ENRON_PERMISSION_DENIED"),
        (FileNotFoundError("missing"), "ENRON_SOURCE_UNAVAILABLE"),
        (OverflowError("out of range"), "ENRON_VALUE_OVERFLOW"),
        (TypeError("INVALID_ENRON_TEXT"), "INVALID_ENRON_TEXT"),
        (
            ValueError("private email text must not be copied"),
            "ENRON_PINNED_READ_FAILED",
        ),
    ],
)
def test_failure_codes_preserve_kind_without_exposing_values(error, reason):
    assert reader._failure_reason(error) == reason


def test_source_timestamp_outside_datetime_range_is_explicit(tmp_path):
    source = source_fixture(tmp_path, [{**ROW, "date": 2**63 - 1}])
    with pytest.raises(EnronReadError) as caught:
        list(iter_record_batches(source))
    assert caught.value.reason == "ENRON_VALUE_OVERFLOW"
    assert caught.value.records_seen == 0
