from array import array
import random

import pytest

from pipewhy.model.labels import LabelDictionary
from pipewhy.model import labels


def test_label_ids_are_stable_across_search_order_and_append():
    dictionary = LabelDictionary()
    names = ["zebra", "a", "é", "", "e\u0301", "A", "a\x00b"]
    for identifier, name in enumerate(names):
        assert dictionary.intern(name) == identifier
    assert len(dictionary) == len(names)
    for identifier, name in enumerate(names):
        assert dictionary.intern(name) == identifier
        assert dictionary.lookup(name) == identifier
        assert dictionary.resolve(identifier) == name
    assert dictionary.intern("0") == len(names)
    assert dictionary.lookup("a") == 1


def test_lookup_matches_independent_mapping_with_random_insertion_order():
    names = [f"label-{index}" for index in range(100)]
    random.Random(42).shuffle(names)
    dictionary = LabelDictionary()
    oracle = {name: index for index, name in enumerate(names)}
    for name in names:
        assert dictionary.intern(name) == oracle[name]
    for name, identifier in oracle.items():
        assert dictionary.lookup(name) == identifier
    with pytest.raises(KeyError):
        dictionary.lookup("absent")


@pytest.mark.parametrize("identifier", [-1, 0, True, 2**64 - 1, "0"])
def test_invalid_identity_does_not_resolve(identifier):
    with pytest.raises(KeyError):
        LabelDictionary().resolve(identifier)


def test_export_is_readonly_and_isolated_from_later_appends():
    dictionary = LabelDictionary()
    dictionary.intern("one")
    snapshot = dictionary.export_arrays()
    assert all(view.readonly for view in snapshot)
    dictionary.intern("two")
    restored = LabelDictionary.from_arrays(*snapshot)
    assert len(restored) == 1
    assert restored.resolve(0) == "one"
    assert restored.intern("three") == 1
    assert dictionary.resolve(1) == "two"


def test_empty_snapshot_roundtrip():
    dictionary = LabelDictionary.from_arrays(*LabelDictionary().export_arrays())
    assert len(dictionary) == 0
    assert dictionary.intern("") == 0


@pytest.mark.parametrize(
    "payload,offsets,lengths,error",
    [
        (b"ab", [0], [], "counts differ"),
        (b"ab", [1], [1], "packed"),
        (b"a", [0], [2**64 - 1], "bounds"),
        (b"aa", [0, 1], [1, 1], "duplicate"),
        (b"ab", [0], [1], "unreferenced"),
    ],
)
def test_malformed_persisted_dictionary(payload, offsets, lengths, error):
    with pytest.raises(ValueError, match=error):
        LabelDictionary.from_arrays(payload, array("Q", offsets), array("Q", lengths))


def test_storage_dtype_is_enforced():
    with pytest.raises(TypeError, match="uint8 bytes"):
        LabelDictionary.from_arrays(array("Q"), array("Q"), array("Q"))


def test_invalid_unicode_cannot_be_silently_normalized():
    with pytest.raises(UnicodeEncodeError):
        LabelDictionary().intern("\ud800")
    with pytest.raises(UnicodeDecodeError):
        LabelDictionary.from_arrays(b"\xff", array("Q", [0]), array("Q", [1]))


def test_capacity_failure_does_not_modify_dictionary(monkeypatch):
    monkeypatch.setattr(labels, "NULL_ID", 2)
    dictionary = LabelDictionary()
    dictionary.intern("a")
    dictionary.intern("b")
    with pytest.raises(OverflowError):
        dictionary.intern("")
    assert len(dictionary) == 2
    assert dictionary.resolve(0) == "a"
    with pytest.raises(OverflowError):
        LabelDictionary().intern("abc")
