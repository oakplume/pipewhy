"""Explicit CUDA integer borrowing with checked residency and producer synchronization."""

from dataclasses import dataclass
from typing import Literal, TypedDict

from pipewhy.model.identities import require_id


@dataclass(frozen=True)
class CudaAvailability:
    available: bool
    reason: Literal[
        "AVAILABLE", "EXTRA_MISSING", "IMPORT_ERROR", "DRIVER_UNAVAILABLE", "NO_DEVICE"
    ]
    device_count: int | None
    driver_version: int | None
    diagnostic: str | None


class _MissingExtra(ImportError):
    """The optional CUDA driver binding is not installed."""


class _CudaInterface(TypedDict):
    version: int
    shape: tuple[int]
    typestr: str
    strides: None
    data: tuple[int, bool]
    stream: int | None


def _success(result, action):
    status, *values = result
    if int(status) != 0:
        raise RuntimeError(f"{action} failed: {status.name}")
    return values


def _driver():
    try:
        # NVIDIA distributes this API as a compiled extension without Python stubs.
        from cuda.bindings import driver  # ty: ignore[unresolved-import]
    except ModuleNotFoundError as error:
        if error.name not in ("cuda", "cuda.bindings", "cuda.bindings.driver"):
            raise
        raise _MissingExtra(
            "CUDA integer views require the pipewhy[cuda] extra"
        ) from error
    _success(driver.cuInit(0), "CUDA driver initialization")
    return driver


def cuda_availability() -> CudaAvailability:
    """Query driver readiness on request; this does not qualify a fingerprint backend."""
    try:
        driver = _driver()
        count = int(_success(driver.cuDeviceGetCount(), "CUDA device enumeration")[0])
        version = int(
            _success(driver.cuDriverGetVersion(), "CUDA driver version query")[0]
        )
    except _MissingExtra as error:
        return CudaAvailability(False, "EXTRA_MISSING", None, None, str(error))
    except ImportError as error:
        return CudaAvailability(False, "IMPORT_ERROR", None, None, str(error))
    except RuntimeError as error:
        return CudaAvailability(False, "DRIVER_UNAVAILABLE", None, None, str(error))
    if count == 0:
        return CudaAvailability(
            False, "NO_DEVICE", 0, version, "CUDA driver reports no devices"
        )
    return CudaAvailability(True, "AVAILABLE", count, version, None)


def _interface(source: object) -> tuple[_CudaInterface, str, int]:
    description = getattr(source, "__cuda_array_interface__", None)
    if (
        type(description) is not dict
        or type(description.get("version")) is not int
        or description["version"] != 3
    ):
        raise TypeError("CUDA borrowing requires CUDA Array Interface version3")
    shape = description.get("shape")
    if (
        type(shape) is not tuple
        or len(shape) != 1
        or type(shape[0]) is not int
        or not 0 <= shape[0] < 2**63
    ):
        raise ValueError("CUDA integer views require one nonnegative dimension")
    typestr = description.get("typestr")
    types = {
        f"{prefix}{kind}{width}": (f"{'u' if kind == 'u' else ''}int{width * 8}", width)
        for kind in ("i", "u")
        for width in (1, 2, 4, 8)
        for prefix in (("|", "<") if width == 1 else ("<",))
    }
    if type(typestr) is not str or typestr not in types:
        raise TypeError("CUDA integer views require a little-endian integer dtype")
    dtype, itemsize = types[typestr]
    strides = description.get("strides")
    if strides is not None and (
        type(strides) is not tuple
        or len(strides) != 1
        or type(strides[0]) is not int
        or strides[0] != itemsize
    ):
        raise ValueError("CUDA integer views require contiguous storage")
    descriptor = description.get("descr")
    scalar_descriptor = (
        type(descriptor) is list
        and len(descriptor) == 1
        and type(descriptor[0]) is tuple
        and descriptor[0] == ("", typestr)
    )
    if description.get("mask") is not None or (
        descriptor is not None and not scalar_descriptor
    ):
        raise ValueError("Masked and structured CUDA views are unsupported")
    data = description.get("data")
    if (
        type(data) is not tuple
        or len(data) != 2
        or type(data[0]) is not int
        or not 0 <= data[0] < 2**64
        or type(data[1]) is not bool
    ):
        raise ValueError("CUDA data must contain a device pointer and readonly flag")
    pointer, readonly = data
    if (
        (shape[0] == 0 and pointer != 0)
        or (shape[0] > 0 and pointer == 0)
        or pointer % itemsize
        or shape[0] * itemsize > 2**63 - 1
        or pointer + shape[0] * itemsize > 2**64
    ):
        raise ValueError("CUDA pointer, alignment or byte range is invalid")
    stream = description.get("stream")
    if stream is not None and (type(stream) is not int or not 0 < stream < 2**64):
        raise ValueError("CUDA producer stream must be None or a positive handle")
    return (
        {
            "version": 3,
            "shape": (shape[0],),
            "typestr": typestr,
            "strides": None,
            "data": (pointer, readonly),
            "stream": stream,
        },
        dtype,
        itemsize,
    )


class CudaIntegerView:
    """Retain a same-device allocation without requesting a payload transfer.

    The producer stream is synchronized before borrowing. Callers must keep aliases
    stable until their consuming work completes, just as with a borrowed CPU view.
    """

    __slots__ = ("_owner", "_interface", "_dtype", "_device_id", "_logical_id")

    def __init__(self, source: object, *, logical_id: int | None = None) -> None:
        if logical_id is not None:
            require_id(logical_id, "Logical ID")
        interface, dtype, itemsize = _interface(source)
        driver = _driver()
        device = int(
            _success(
                driver.cuCtxGetDevice(), "CUDA borrowing requires a current context"
            )[0]
        )
        context = int(
            _success(driver.cuCtxGetCurrent(), "CUDA current-context query")[0]
        )
        pointer = interface["data"][0]
        if interface["shape"][0]:
            attribute = driver.CUpointer_attribute
            memory_type = _success(
                driver.cuPointerGetAttribute(
                    attribute.CU_POINTER_ATTRIBUTE_MEMORY_TYPE, pointer
                ),
                "CUDA pointer memory query",
            )[0]
            managed = _success(
                driver.cuPointerGetAttribute(
                    attribute.CU_POINTER_ATTRIBUTE_IS_MANAGED, pointer
                ),
                "CUDA managed-memory query",
            )[0]
            ordinal = int(
                _success(
                    driver.cuPointerGetAttribute(
                        attribute.CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL, pointer
                    ),
                    "CUDA pointer device query",
                )[0]
            )
            allocation_context = int(
                _success(
                    driver.cuPointerGetAttribute(
                        attribute.CU_POINTER_ATTRIBUTE_CONTEXT, pointer
                    ),
                    "CUDA allocation-context query",
                )[0]
            )
            if (
                int(memory_type) != int(driver.CUmemorytype.CU_MEMORYTYPE_DEVICE)
                or managed
                or ordinal != device
                or allocation_context != context
            ):
                raise ValueError(
                    "CUDA borrowing requires unmanaged memory in the current device context"
                )
            base, allocation = _success(
                driver.cuMemGetAddressRange(pointer), "CUDA allocation range query"
            )
            if (
                not int(base)
                <= pointer
                <= pointer + interface["shape"][0] * itemsize
                <= int(base) + int(allocation)
            ):
                raise ValueError("CUDA view extends beyond its device allocation")
        stream = interface["stream"]
        if stream is not None:
            _success(
                driver.cuStreamSynchronize(driver.CUstream(stream)),
                "CUDA producer stream synchronization",
            )
        self._owner = source
        self._interface: _CudaInterface = {**interface, "stream": None}
        self._dtype = dtype
        self._device_id = device
        self._logical_id = logical_id

    @property
    def __cuda_array_interface__(self) -> _CudaInterface:
        return self._interface.copy()

    @property
    def logical_id(self) -> int | None:
        return self._logical_id

    @property
    def device(self) -> Literal["cuda"]:
        return "cuda"

    @property
    def device_id(self) -> int:
        return self._device_id

    @property
    def dtype(self) -> str:
        return self._dtype

    @property
    def length(self) -> int:
        return self._interface["shape"][0]

    @property
    def readonly(self) -> bool:
        return self._interface["data"][1]
