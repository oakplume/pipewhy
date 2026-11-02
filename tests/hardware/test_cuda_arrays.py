from contextlib import contextmanager
import ctypes
import gc
from importlib import import_module
import weakref

import pytest

from pipewhy.model.cuda import CudaIntegerView, cuda_availability

pytestmark = pytest.mark.cuda


def success(result):
    status, *values = result
    assert int(status) == 0, status
    return values


@pytest.fixture(scope="module")
def driver():
    readiness = cuda_availability()
    assert readiness.available, readiness
    driver = import_module("cuda.bindings.driver")
    previous = success(driver.cuCtxGetCurrent())[0]
    device = success(driver.cuDeviceGet(0))[0]
    context = success(driver.cuDevicePrimaryCtxRetain(device))[0]
    success(driver.cuCtxSetCurrent(context))
    try:
        yield driver
    finally:
        success(driver.cuCtxSetCurrent(previous))
        success(driver.cuDevicePrimaryCtxRelease(device))


@contextmanager
def allocation(driver, size):
    pointer = success(driver.cuMemAlloc(size))[0] if size else 0
    try:
        stream = success(driver.cuStreamCreate(0))[0]
        try:
            if size:
                success(driver.cuMemsetD8Async(pointer, 5, size, stream))
            yield int(pointer), int(stream)
        finally:
            success(driver.cuStreamSynchronize(stream))
            success(driver.cuStreamDestroy(stream))
    finally:
        if size:
            success(driver.cuMemFree(pointer))


class Provider:
    def __init__(self, pointer, stream, *, length=4, typestr="<u8", **changes):
        self.__cuda_array_interface__ = {
            "version": 3,
            "shape": (length,),
            "typestr": typestr,
            "data": (pointer, False),
            "strides": None,
            "stream": stream,
            **changes,
        }


@pytest.mark.parametrize("kind", ["i", "u"])
@pytest.mark.parametrize("width", [1, 2, 4, 8])
def test_real_device_dtype_pointer_bytes_and_producer_stream(driver, kind, width):
    size = 4 * width
    with allocation(driver, size) as (pointer, stream):
        prefix = "|" if width == 1 else "<"
        source = Provider(pointer, stream, typestr=f"{prefix}{kind}{width}")
        view = CudaIntegerView(source, logical_id=0)
        assert (view.device_id, view.length, view.dtype, view.logical_id) == (
            0,
            4,
            f"{'u' if kind == 'u' else ''}int{width * 8}",
            0,
        )
        description = view.__cuda_array_interface__
        assert description["data"] == (pointer, False) and description["stream"] is None
        success(driver.cuStreamQuery(driver.CUstream(stream)))
        copied = ctypes.create_string_buffer(size)
        success(
            driver.cuMemcpyDtoH(ctypes.addressof(copied), description["data"][0], size)
        )
        assert copied.raw == b"\x05" * size


def test_real_interior_readonly_view_stays_inside_allocation(driver):
    with allocation(driver, 64) as (pointer, stream):
        view = CudaIntegerView(
            Provider(pointer + 16, stream, length=3, data=(pointer + 16, True))
        )
        assert view.readonly and view.length == 3
        assert view.__cuda_array_interface__["data"] == (pointer + 16, True)
        copied = ctypes.create_string_buffer(24)
        success(driver.cuMemcpyDtoH(ctypes.addressof(copied), pointer + 16, 24))
        assert copied.raw == b"\x05" * 24


def test_real_empty_view_keeps_null_pointer_without_allocating_payload(driver):
    with allocation(driver, 0) as (pointer, stream):
        view = CudaIntegerView(Provider(pointer, stream, length=0))
        assert view.length == 0 and view.__cuda_array_interface__["data"] == (0, False)


def test_real_scalar_descriptor_preserves_the_same_allocation(driver):
    with allocation(driver, 32) as (pointer, stream):
        view = CudaIntegerView(Provider(pointer, stream, descr=[("", "<u8")]))
        assert (
            view.dtype == "uint64"
            and view.__cuda_array_interface__["data"][0] == pointer
        )


def test_real_allocation_provider_lifetime_is_retained_until_view_release(driver):
    with allocation(driver, 32) as (pointer, stream):
        source = Provider(pointer, stream)
        owner = weakref.ref(source)
        view = CudaIntegerView(source)
        del source
        gc.collect()
        assert owner() is not None
        assert view.__cuda_array_interface__["data"][0] == pointer
        del view
        gc.collect()
        assert owner() is None


@pytest.mark.parametrize(
    "kind", ["host", "float", "strided", "host-pointer", "outside-allocation"]
)
def test_real_driver_and_protocol_reject_unsupported_input(driver, kind):
    with allocation(driver, 32) as (pointer, stream):
        source = Provider(pointer, stream)
        host = ctypes.create_string_buffer(32)
        if kind == "host":
            source = host
        elif kind == "float":
            source.__cuda_array_interface__["typestr"] = "<f8"
        elif kind == "strided":
            source.__cuda_array_interface__["strides"] = (16,)
        elif kind == "host-pointer":
            source.__cuda_array_interface__["data"] = (ctypes.addressof(host), False)
        else:
            source.__cuda_array_interface__["shape"] = (8,)
        with pytest.raises((TypeError, ValueError, RuntimeError)):
            CudaIntegerView(source)
