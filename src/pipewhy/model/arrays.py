"""CPU buffer borrowing; serialization and normalization are separate operations."""

from collections.abc import Buffer
import sys
from typing import Literal


class IntegerView:
    """Borrow contiguous integer storage while retaining the exporting owner."""

    __slots__ = ("_buffer", "_logical_id")

    def __init__(self, source: Buffer, *, logical_id: int | None = None) -> None:
        if logical_id is not None and (
            type(logical_id) is not int or not 0 <= logical_id < 2**64 - 1
        ):
            raise ValueError("Logical ID must be a non-sentinel uint64 or None")
        view = memoryview(source)
        if view.ndim != 1:
            raise ValueError("IntegerView requires one-dimensional storage")
        if not view.c_contiguous:
            raise ValueError("IntegerView requires C-contiguous storage")
        if view.format not in "bBhHiIlLqQ" or len(view.format) != 1:
            raise TypeError(f"Unsupported native integer format: {view.format}")
        if sys.byteorder != "little":
            raise ValueError("CPU borrowing currently requires a little-endian host")
        self._buffer = view
        self._logical_id = logical_id

    @property
    def buffer(self) -> memoryview:
        return self._buffer

    @property
    def logical_id(self) -> int | None:
        return self._logical_id

    @property
    def device(self) -> Literal["cpu"]:
        return "cpu"

    @property
    def device_id(self) -> None:
        return None

    @property
    def dtype(self) -> str:
        prefix = "int" if self.buffer.format.islower() else "uint"
        return f"{prefix}{self.buffer.itemsize * 8}"

    @property
    def length(self) -> int:
        return len(self.buffer)

    @property
    def readonly(self) -> bool:
        return self.buffer.readonly
