from array import array
import gc
from typing import Literal

import pytest

from pipewhy.model import IntegerView
from pipewhy.model import arrays


@pytest.mark.parametrize(
    "format,values,dtype",
    [
        ("b", [-128, 127], "int8"),
        ("B", [0, 255], "uint8"),
        ("h", [-32768, 32767], "int16"),
        ("H", [0, 65535], "uint16"),
        ("i", [-1, 1], "int32"),
        ("I", [0, 2**32 - 1], "uint32"),
        ("q", [-(2**63), 2**63 - 1], "int64"),
        ("Q", [0, 2**64 - 1], "uint64"),
    ],
)
def test_native_integer_width_and_values(
    format: Literal["b", "B", "h", "H", "i", "I", "q", "Q"], values, dtype
):
    view = IntegerView(array(format, values))
    assert view.dtype == dtype
    assert view.length == 2
    assert view.buffer.tolist() == values


def test_empty_array_is_valid():
    view = IntegerView(array("Q"))
    assert view.length == 0
    assert view.dtype == "uint64"


def test_borrow_retains_owner_and_observes_alias_writes():
    source = array("Q", [10, 20])
    view = IntegerView(source)
    source[1] = 30
    del source
    gc.collect()
    assert view.buffer.tolist() == [10, 30]
    assert view.readonly is False


def test_readonly_byte_buffer():
    view = IntegerView(b"abc")
    assert view.readonly is True
    assert view.dtype == "uint8"
    assert view.buffer.tolist() == [97, 98, 99]


def test_noncontiguous_input_is_rejected():
    with pytest.raises(ValueError, match="C-contiguous"):
        IntegerView(memoryview(array("Q", [1, 2, 3, 4]))[::2])


def test_multidimensional_input_is_rejected():
    with pytest.raises(ValueError, match="one-dimensional"):
        IntegerView(memoryview(bytearray(4)).cast("B", shape=[2, 2]))


def test_float_input_is_rejected():
    with pytest.raises(TypeError, match="integer format"):
        IntegerView(array("d", [1.0]))


def test_wrong_host_endianness_is_explicit(monkeypatch):
    monkeypatch.setattr(arrays.sys, "byteorder", "big")
    with pytest.raises(ValueError, match="little-endian"):
        IntegerView(array("Q", [1]))


@pytest.mark.parametrize("identity", [None, 0, 2**64 - 2])
def test_descriptor_identity_and_device_are_explicit(identity):
    view = IntegerView(array("Q", [1]), logical_id=identity)
    assert view.logical_id == identity
    assert view.device == "cpu"
    assert view.device_id is None


@pytest.mark.parametrize("identity", [-1, 2**64 - 1, 2**64, True, 1.5, "1"])
def test_invalid_logical_identity_is_rejected(identity):
    with pytest.raises(ValueError, match="Logical ID"):
        IntegerView(array("Q", [1]), logical_id=identity)


def test_public_descriptor_cannot_replace_validated_buffer():
    view = IntegerView(array("Q", [1]))
    with pytest.raises(AttributeError):
        setattr(view, "buffer", memoryview(array("d", [1])))
    with pytest.raises(AttributeError):
        setattr(view, "logical_id", 2)


def test_unaligned_buffer_uses_byte_safe_cpu_access():
    source = bytearray(b"\xff" + (2**63 + 5).to_bytes(8, "little"))
    unaligned = memoryview(source)[1:].cast("Q")
    view = IntegerView(unaligned)
    assert view.dtype == "uint64"
    assert view.buffer[0] == 2**63 + 5
    assert view.buffer.obj is source


def test_original_view_release_does_not_release_the_borrow():
    source = memoryview(array("Q", [50]))
    view = IntegerView(source)
    source.release()
    assert view.buffer[0] == 50


def test_explicit_release_invalidates_consumption():
    view = IntegerView(array("Q", [50]))
    view.buffer.release()
    with pytest.raises(ValueError, match="released memoryview"):
        _ = view.length


def test_zero_dimensional_buffer_is_rejected():
    source = memoryview(bytearray(8)).cast("Q", shape=[])
    with pytest.raises(ValueError, match="one-dimensional"):
        IntegerView(source)
