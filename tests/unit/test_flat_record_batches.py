from array import array

import pytest

from pipewhy.fingerprint.cpu import RecordBatch as CpuRecordBatch
from pipewhy.normalize.batches import RecordBatch, batch_views, validate_record_words
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


def test_backend_neutral_batch_protocol_is_the_existing_cpu_protocol():
    assert CpuRecordBatch is RecordBatch
    record = encode_record([(0, 42)])
    batch = RecordBatch(
        Profile.STRICT.identity,
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
    )
    pool, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
    assert pool.tolist() == [1, 2, 1, 0, 4, 1, 42]
    assert offsets.tolist() == [0] and lengths.tolist() == [7]
    assert pool.obj is record.words
    assert batch.profile_id == Profile.STRICT.identity


def test_out_of_order_physical_slices_and_unused_pool_words_are_valid():
    pool = array("Q", [999, 1, 2, 0, 999, 1, 2, 1, 0, 4, 1, 42, 999])
    views = batch_views(pool, array("Q", [5, 1]), array("Q", [7, 3]))
    assert views[0].tolist() == pool.tolist()
    assert views[1].tolist() == [5, 1]
    assert validate_record_words(views[0][5:12]).tolist() == [1, 2, 1, 0, 4, 1, 42]


def test_empty_batch_has_no_inferred_record_or_profile():
    views = batch_views(array("Q"), array("Q"), array("Q"))
    assert [view.tolist() for view in views] == [[], [], []]


def test_bad_later_record_is_rejected_before_any_views_are_returned():
    with pytest.raises(ValueError, match="header"):
        batch_views(
            array("Q", [1, 2, 0, 99, 2, 0]), array("Q", [0, 3]), array("Q", [3, 3])
        )
