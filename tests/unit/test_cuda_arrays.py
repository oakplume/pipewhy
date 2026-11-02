import builtins
from enum import IntEnum
import gc
import sys
from types import ModuleType, SimpleNamespace
import weakref

import pytest

from pipewhy.model import cuda as module


class Code(IntEnum):
    SUCCESS = 0
    INVALID_VALUE = 1


class Driver:
    CUpointer_attribute = SimpleNamespace(
        CU_POINTER_ATTRIBUTE_MEMORY_TYPE="memory",
        CU_POINTER_ATTRIBUTE_IS_MANAGED="managed",
        CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL="ordinal",
        CU_POINTER_ATTRIBUTE_CONTEXT="allocation_context",
    )
    CUmemorytype = SimpleNamespace(CU_MEMORYTYPE_DEVICE=2)
    CUstream = int

    def __init__(self):
        self.calls = []
        self.fail = None
        self.attributes = {
            "memory": 2,
            "managed": False,
            "ordinal": 0,
            "allocation_context": 32,
        }
        self.region = (4096, 64)
        self.count = 1

    def result(self, action, *values):
        self.calls.append(action)
        return (Code.INVALID_VALUE if self.fail == action else Code.SUCCESS, *values)

    def cuInit(self, flags):
        assert flags == 0
        return self.result("initialize")

    def cuDeviceGetCount(self):
        return self.result("count", self.count)

    def cuDriverGetVersion(self):
        return self.result("version", 12070)

    def cuCtxGetDevice(self):
        return self.result("context", 0)

    def cuCtxGetCurrent(self):
        return self.result("current_context", 32)

    def cuPointerGetAttribute(self, attribute, pointer):
        assert pointer == 4096
        return self.result(attribute, self.attributes[attribute])

    def cuMemGetAddressRange(self, pointer):
        assert pointer == 4096
        return self.result("range", *self.region)

    def cuStreamSynchronize(self, stream):
        return self.result(f"stream:{stream}")


class Source:
    def __init__(self, **changes):
        self.__cuda_array_interface__ = {
            "version": 3,
            "shape": (3,),
            "typestr": "<u8",
            "strides": None,
            "data": (4096, False),
            "stream": None,
            **changes,
        }


@pytest.fixture
def driver(monkeypatch):
    driver = Driver()
    bindings = ModuleType("cuda.bindings")
    setattr(bindings, "driver", driver)
    monkeypatch.setitem(sys.modules, "cuda.bindings", bindings)
    return driver


@pytest.mark.parametrize("stream", [None, 1, 2, 128])
def test_device_view_borrows_checked_allocation_and_retains_owner(driver, stream):
    source = Source(stream=stream, data=(4096, True))
    owner = weakref.ref(source)
    view = module.CudaIntegerView(source, logical_id=0)
    del source
    gc.collect()
    assert owner() is not None
    assert (
        view.device,
        view.device_id,
        view.dtype,
        view.length,
        view.readonly,
        view.logical_id,
    ) == ("cuda", 0, "uint64", 3, True, 0)
    assert view.__cuda_array_interface__ == {
        "version": 3,
        "shape": (3,),
        "typestr": "<u8",
        "strides": None,
        "data": (4096, True),
        "stream": None,
    }
    exported = view.__cuda_array_interface__
    exported["data"] = (8192, False)
    assert view.__cuda_array_interface__["data"] == (4096, True)
    assert driver.calls == [
        "initialize",
        "context",
        "current_context",
        "memory",
        "managed",
        "ordinal",
        "allocation_context",
        "range",
    ] + ([] if stream is None else [f"stream:{stream}"])
    del view
    gc.collect()
    assert owner() is None


@pytest.mark.parametrize("kind", ["i", "u"])
@pytest.mark.parametrize("width", [1, 2, 4, 8])
def test_supported_integer_widths_and_contiguous_strides(driver, kind, width):
    view = module.CudaIntegerView(Source(typestr=f"<{kind}{width}", strides=(width,)))
    assert view.dtype == f"{'u' if kind == 'u' else ''}int{8 * width}"
    assert view.length == 3 and view.logical_id is None


@pytest.mark.parametrize("typestr", ["|i1", "|u1"])
def test_one_byte_dtypes_have_no_endian_ambiguity(driver, typestr):
    assert module.CudaIntegerView(Source(typestr=typestr)).dtype == (
        "uint8" if typestr == "|u1" else "int8"
    )


def test_empty_device_view_does_not_query_a_null_pointer(driver):
    view = module.CudaIntegerView(Source(shape=(0,), data=(0, False)))
    assert view.length == 0 and not view.readonly
    assert driver.calls == ["initialize", "context", "current_context"]


def test_redundant_scalar_descriptor_agrees_with_dtype(driver):
    view = module.CudaIntegerView(Source(descr=[("", "<u8")]))
    assert view.dtype == "uint64" and view.__cuda_array_interface__["typestr"] == "<u8"


@pytest.mark.parametrize(
    "changes,error",
    [
        ({"version": 2}, TypeError),
        ({"version": True}, TypeError),
        ({"shape": (1, 2)}, ValueError),
        ({"shape": [3]}, ValueError),
        ({"shape": (True,)}, ValueError),
        ({"shape": (-1,)}, ValueError),
        ({"shape": (2**63,)}, ValueError),
        ({"typestr": ">u8"}, TypeError),
        ({"typestr": "<f8"}, TypeError),
        ({"typestr": None}, TypeError),
        ({"strides": (16,)}, ValueError),
        ({"strides": [8]}, ValueError),
        ({"strides": (True,)}, ValueError),
        ({"mask": object()}, ValueError),
        ({"descr": [("field", "<u8")]}, ValueError),
        ({"descr": []}, ValueError),
        ({"descr": [("", ">u8")]}, ValueError),
        ({"descr": (("", "<u8"),)}, ValueError),
        ({"descr": [["", "<u8"]]}, ValueError),
        ({"descr": [("", "<u8"), ("", "<u8")]}, ValueError),
        ({"data": [4096, False]}, ValueError),
        ({"data": (True, False)}, ValueError),
        ({"data": (-1, False)}, ValueError),
        ({"data": (2**64, False)}, ValueError),
        ({"data": (4096, 0)}, ValueError),
        ({"data": (0, False)}, ValueError),
        ({"data": (4097, False)}, ValueError),
        ({"shape": (0,)}, ValueError),
        ({"shape": (2**61,)}, ValueError),
        ({"data": (2**64 - 8, False)}, ValueError),
        ({"stream": 0}, ValueError),
        ({"stream": True}, ValueError),
        ({"stream": -1}, ValueError),
        ({"stream": 2**64}, ValueError),
    ],
)
def test_invalid_descriptor_fails_before_loading_driver(driver, changes, error):
    with pytest.raises(error):
        module.CudaIntegerView(Source(**changes))
    assert driver.calls == []


@pytest.mark.parametrize(
    "source",
    [
        None,
        object(),
        [],
        SimpleNamespace(__cuda_array_interface__=[]),
        SimpleNamespace(__cuda_array_interface__={}),
    ],
)
def test_host_objects_and_missing_protocol_are_not_implicitly_transferred(
    driver, source
):
    with pytest.raises(TypeError, match="Interface version3"):
        module.CudaIntegerView(source)
    assert driver.calls == []


@pytest.mark.parametrize("logical_id", [True, -1, 2**64 - 1, "0"])
def test_invalid_logical_id_is_rejected_without_device_work(driver, logical_id):
    with pytest.raises((TypeError, ValueError)):
        module.CudaIntegerView(Source(), logical_id=logical_id)
    assert driver.calls == []


@pytest.mark.parametrize(
    "attribute,value",
    [("memory", 1), ("managed", True), ("ordinal", 1), ("allocation_context", 64)],
)
def test_host_managed_and_other_device_allocations_are_rejected(
    driver, attribute, value
):
    driver.attributes[attribute] = value
    with pytest.raises(
        ValueError, match="unmanaged memory in the current device context"
    ):
        module.CudaIntegerView(Source())
    assert "range" not in driver.calls


@pytest.mark.parametrize("region", [(4096, 16), (4104, 64)])
def test_view_cannot_escape_the_queried_device_allocation(driver, region):
    driver.region = region
    with pytest.raises(ValueError, match="beyond its device allocation"):
        module.CudaIntegerView(Source())


@pytest.mark.parametrize(
    "action",
    [
        "initialize",
        "context",
        "current_context",
        "memory",
        "managed",
        "ordinal",
        "allocation_context",
        "range",
        "stream:128",
    ],
)
def test_driver_errors_remain_actionable_and_stop_borrowing(driver, action):
    driver.fail = action
    with pytest.raises(RuntimeError, match="INVALID_VALUE"):
        module.CudaIntegerView(Source(stream=128))
    assert driver.calls[-1] == action


@pytest.mark.parametrize("count,reason", [(0, "NO_DEVICE"), (1, "AVAILABLE")])
def test_explicit_availability_does_not_claim_backend_parity(driver, count, reason):
    driver.count = count
    result = module.cuda_availability()
    assert (
        result.available,
        result.reason,
        result.device_count,
        result.driver_version,
    ) == (count > 0, reason, count, 12070)
    assert bool(result.diagnostic) == (count == 0)
    assert driver.calls == ["initialize", "count", "version"]


@pytest.mark.parametrize("action", ["initialize", "count", "version"])
def test_driver_readiness_reports_failure_with_its_diagnostic(driver, action):
    driver.fail = action
    result = module.cuda_availability()
    assert not result.available and result.reason == "DRIVER_UNAVAILABLE"
    assert result.device_count is None and result.driver_version is None
    assert result.diagnostic is not None and "INVALID_VALUE" in result.diagnostic


@pytest.mark.parametrize(
    "missing", ["cuda", "cuda.bindings", "cuda.bindings.driver", "cuda.pathfinder"]
)
def test_optional_and_transitive_import_failures_remain_distinct(monkeypatch, missing):
    original = builtins.__import__

    def broken(name, *arguments, **keywords):
        if name == "cuda.bindings":
            raise ModuleNotFoundError("missing " + missing, name=missing)
        return original(name, *arguments, **keywords)

    monkeypatch.setattr(builtins, "__import__", broken)
    result = module.cuda_availability()
    expected = "IMPORT_ERROR" if missing == "cuda.pathfinder" else "EXTRA_MISSING"
    assert result.reason == expected and not result.available
    assert result.device_count is None and result.driver_version is None
    assert result.diagnostic is not None
    with pytest.raises(ImportError) as caught:
        module.CudaIntegerView(Source())
    if expected == "EXTRA_MISSING":
        assert "pipewhy[cuda]" in str(caught.value)
        assert isinstance(caught.value.__cause__, ModuleNotFoundError)
    else:
        assert (
            isinstance(caught.value, ModuleNotFoundError)
            and caught.value.name == missing
        )
