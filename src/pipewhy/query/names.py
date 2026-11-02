"""Bounded selected labels retaining original captured dictionary identities."""

from array import array
from bisect import bisect_left
from typing import NamedTuple


class SelectedNames(NamedTuple):
    name_ids: memoryview
    payload: memoryview
    offsets: memoryview
    lengths: memoryview

    def resolve(self, name_id: int) -> str:
        if type(name_id) is not int:
            raise KeyError(name_id)
        row = bisect_left(self.name_ids, name_id)
        if row == len(self.name_ids) or self.name_ids[row] != name_id:
            raise KeyError(name_id)
        start = self.offsets[row]
        return bytes(self.payload[start : start + self.lengths[row]]).decode("utf-8")


def select_names(catalog, identifiers, budget):
    return select_text(
        identifiers, catalog.name_byte_length, catalog.resolve_name, budget
    )


def select_text(identifiers, byte_length, resolve, budget):
    names, offsets, lengths = array("Q"), array("Q"), array("Q")
    payload = bytearray()
    for identifier in sorted(identifiers):
        if names and names[-1] == identifier:
            continue
        length = byte_length(identifier)
        if length > budget - len(payload):
            return None
        names.append(identifier)
        offsets.append(len(payload))
        lengths.append(length)
        payload.extend(resolve(identifier).encode("utf-8"))
    return SelectedNames(
        memoryview(names.tobytes()).cast("Q"),
        memoryview(bytes(payload)),
        memoryview(offsets.tobytes()).cast("Q"),
        memoryview(lengths.tobytes()).cast("Q"),
    )


def empty_names() -> SelectedNames:
    return SelectedNames(
        memoryview(b"").cast("Q"),
        memoryview(b""),
        memoryview(b"").cast("Q"),
        memoryview(b"").cast("Q"),
    )
