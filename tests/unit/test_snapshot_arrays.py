from array import array
from dataclasses import FrozenInstanceError
from hashlib import sha256
import os

import pytest

from pipewhy.snapshots.arrays import (
    ArrayDescriptor,
    IntegerFormat,
    StorageIntegrityError,
    read_array,
    write_array,
)


@pytest.mark.parametrize(
    "code,dtype,values,expected",
    [
        ("b", "int8", [-128, 127], b"\x80\x7f"),
        ("B", "uint8", [0, 255], b"\x00\xff"),
        ("h", "int16", [-32768, 32767], b"\x00\x80\xff\x7f"),
        ("H", "uint16", [0, 65535], b"\x00\x00\xff\xff"),
        ("i", "int32", [-(2**31), 2**31 - 1], b"\x00\x00\x00\x80\xff\xff\xff\x7f"),
        ("I", "uint32", [0, 2**32 - 1], bytes(4) + b"\xff" * 4),
        (
            "q",
            "int64",
            [-(2**63), 2**63 - 1],
            bytes(7) + b"\x80" + b"\xff" * 7 + b"\x7f",
        ),
        ("Q", "uint64", [0, 2**64 - 1], bytes(8) + b"\xff" * 8),
    ],
)
@pytest.mark.parametrize("empty", [True, False])
def test_integer_payloads_match_independent_little_endian_bytes(
    tmp_path, code: IntegerFormat, dtype, values, expected, empty
):
    source = array(code, [] if empty else values)
    payload = b"" if empty else expected
    descriptor = write_array(tmp_path, "source_values", source)
    assert descriptor.dtype == dtype
    assert descriptor.count == len(source)
    assert descriptor.byte_length == len(payload)
    assert descriptor.checksum == sha256(payload).hexdigest()
    assert (tmp_path / "array-source_values.bin").read_bytes() == payload
    restored = read_array(tmp_path, descriptor)
    assert restored.readonly
    assert restored.tolist() == source.tolist()
    assert (
        ArrayDescriptor.from_dict(descriptor.name, descriptor.to_dict()) == descriptor
    )
    if source:
        source[0] = 1
        assert read_array(tmp_path, descriptor).tolist() == values


def test_published_payload_is_not_overwritten(tmp_path):
    original = write_array(tmp_path, "con", array("Q", [42]))
    assert original.filename == "array-con.bin"
    with pytest.raises(FileExistsError):
        write_array(tmp_path, "con", array("Q", [7]))
    assert read_array(tmp_path, original).tolist() == [42]
    with pytest.raises(FrozenInstanceError):
        setattr(original, "count", 0)


@pytest.mark.parametrize("payload", [b"", b"\x00" * 7, b"\x00" * 9, b"\x00" * 8])
def test_truncated_extended_and_same_size_corruption_is_reported(tmp_path, payload):
    descriptor = write_array(tmp_path, "state", array("Q", [42]))
    (tmp_path / descriptor.filename).write_bytes(payload)
    with pytest.raises(StorageIntegrityError, match="mismatch"):
        read_array(tmp_path, descriptor)


@pytest.mark.parametrize(
    "name", ["", "../escape", "MixedCase", "a.b", "é", "a" * 65, None]
)
def test_invalid_payload_names_never_create_files(tmp_path, name):
    with pytest.raises(ValueError, match="Array names"):
        write_array(tmp_path, name, array("Q", [1]))
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "dtype,count,length,checksum,message",
    [
        ("float64", 1, 8, "0" * 64, "dtype"),
        (None, 1, 8, "0" * 64, "dtype"),
        ("uint64", True, 8, "0" * 64, "must be uint64"),
        ("uint64", -1, 8, "0" * 64, "must be uint64"),
        ("uint64", 2**64, 8, "0" * 64, "must be uint64"),
        ("uint64", 1, 7, "0" * 64, "disagree"),
        ("uint64", 1, 8, "A" * 64, "SHA-256"),
        ("uint64", 1, 8, "a" * 63, "SHA-256"),
        ("uint64", 1, 8, None, "SHA-256"),
    ],
)
def test_malformed_descriptors_fail(dtype, count, length, checksum, message):
    with pytest.raises(ValueError, match=message):
        ArrayDescriptor("values", dtype, count, length, checksum)


@pytest.mark.parametrize(
    "key,value,message",
    [
        ("count", 1, "decimal strings"),
        ("count", "1.0", "decimal strings"),
        ("count", "١", "decimal strings"),
        ("count", str(2**64), "exceeds uint64"),
        ("endianness", "big", "little-endian"),
        ("file", "../escape", "filename"),
        ("extra", "ignored", "field set"),
    ],
)
def test_reader_does_not_coerce_or_ignore_malformed_metadata(key, value, message):
    descriptor = ArrayDescriptor("values", "uint64", 1, 8, "0" * 64)
    metadata = descriptor.to_dict()
    metadata[key] = value
    with pytest.raises(ValueError, match=message):
        ArrayDescriptor.from_dict("values", metadata)


def test_noninteger_or_noncontiguous_inputs_are_rejected(tmp_path):
    with pytest.raises(TypeError):
        write_array(tmp_path, "values", array("d", [1.0]))
    with pytest.raises(ValueError):
        write_array(tmp_path, "values", memoryview(array("Q", [1, 2, 3]))[::2])


def test_sync_failure_propagates_and_preserves_incomplete_file(tmp_path, monkeypatch):
    def failure(descriptor):
        raise OSError("injected fsync failure")

    monkeypatch.setattr(os, "fsync", failure)
    with pytest.raises(OSError, match="injected fsync failure"):
        write_array(tmp_path, "values", array("Q", [42]))
    assert (tmp_path / "array-values.bin").read_bytes() == (42).to_bytes(8, "little")


def test_missing_payload_is_visible(tmp_path):
    descriptor = ArrayDescriptor("values", "uint64", 1, 8, "0" * 64)
    with pytest.raises(FileNotFoundError):
        read_array(tmp_path, descriptor)
