"""Append-stable label IDs over flat UTF-8 bytes and integer offsets."""

from array import array
from collections.abc import Buffer

from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID


class LabelDictionary:
    """IDs survive export/reload and appends; label equality uses exact bytes, not hashes."""

    def __init__(self) -> None:
        self._payload = bytearray()
        self._offsets = array("Q")
        self._lengths = array("Q")
        self._ordered_ids = array("Q")

    def __len__(self) -> int:
        return len(self._offsets)

    def _bytes(self, identifier: int) -> bytes:
        offset = self._offsets[identifier]
        return bytes(self._payload[offset : offset + self._lengths[identifier]])

    def _find(self, encoded: bytes) -> tuple[int, int | None]:
        left, right = 0, len(self._ordered_ids)
        while left < right:
            middle = (left + right) // 2
            identifier = self._ordered_ids[middle]
            current = self._bytes(identifier)
            if current == encoded:
                return middle, identifier
            if current < encoded:
                left = middle + 1
            else:
                right = middle
        return left, None

    def lookup(self, label: str) -> int:
        _, identifier = self._find(label.encode("utf-8"))
        if identifier is None:
            raise KeyError(label)
        return identifier

    def intern(self, label: str) -> int:
        encoded = label.encode("utf-8")
        position, identifier = self._find(encoded)
        if identifier is not None:
            return identifier
        if len(self) >= NULL_ID or len(encoded) > NULL_ID - len(self._payload):
            raise OverflowError("Label dictionary exceeds uint64 capacity")
        identifier = len(self)
        self._offsets.append(len(self._payload))
        self._lengths.append(len(encoded))
        self._payload.extend(encoded)
        self._ordered_ids.insert(position, identifier)
        return identifier

    def resolve(self, identifier: int) -> str:
        self.encoded_length(identifier)
        return self._bytes(identifier).decode("utf-8")

    def encoded_length(self, identifier: int) -> int:
        if type(identifier) is not int or not 0 <= identifier < len(self):
            raise KeyError(identifier)
        return self._lengths[identifier]

    def export_arrays(self) -> tuple[memoryview, memoryview, memoryview]:
        """Return an owned, read-only snapshot: UTF-8 payload, offsets, lengths."""
        return (
            memoryview(bytes(self._payload)),
            memoryview(array("Q", self._offsets)).toreadonly(),
            memoryview(array("Q", self._lengths)).toreadonly(),
        )

    @classmethod
    def from_arrays(
        cls, payload: Buffer, offsets: Buffer, lengths: Buffer
    ) -> LabelDictionary:
        views = [IntegerView(source) for source in (payload, offsets, lengths)]
        if [view.dtype for view in views] != ["uint8", "uint64", "uint64"]:
            raise TypeError(
                "Label storage requires uint8 bytes and uint64 offsets/lengths"
            )
        if views[1].length != views[2].length:
            raise ValueError("Label offset and length counts differ")
        result = cls()
        cursor = 0
        for index, (offset, length) in enumerate(zip(views[1].buffer, views[2].buffer)):
            if offset != cursor or length > views[0].length - cursor:
                raise ValueError(
                    "Label slices must be packed and within payload bounds"
                )
            encoded = bytes(views[0].buffer[offset : offset + length])
            if result.intern(encoded.decode("utf-8")) != index:
                raise ValueError("Persisted label dictionary contains duplicate labels")
            cursor += length
        if cursor != views[0].length:
            raise ValueError("Label payload contains unreferenced bytes")
        return result
