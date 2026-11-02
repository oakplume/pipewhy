"""Merge persistent ID indexes without changing either snapshot's row order."""

from array import array
from collections.abc import Buffer
from typing import NamedTuple

from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID


class Alignment(NamedTuple):
    artifact_ids: array[int]
    before_indices: array[int]
    after_indices: array[int]


def _indexed_ids(
    source: Buffer, *, label: str = "Artifact IDs"
) -> tuple[memoryview, array[int]]:
    view = IntegerView(source)
    if view.dtype != "uint64":
        raise TypeError(f"{label} require uint64 storage")
    words = view.buffer
    order = array("Q", sorted(range(view.length), key=words.__getitem__))
    previous = None
    for index in order:
        identifier = words[index]
        if identifier == NULL_ID or identifier == previous:
            raise ValueError(f"{label} must be unique and non-sentinel")
        previous = identifier
    return words, order


def align_artifacts(before: Buffer, after: Buffer) -> Alignment:
    before_ids, before_order = _indexed_ids(before)
    after_ids, after_order = _indexed_ids(after)
    identifiers, before_indices, after_indices = array("Q"), array("Q"), array("Q")
    left = right = 0
    while left < len(before_order) or right < len(after_order):
        before_id = (
            before_ids[before_order[left]] if left < len(before_order) else NULL_ID
        )
        after_id = (
            after_ids[after_order[right]] if right < len(after_order) else NULL_ID
        )
        identifier = min(before_id, after_id)
        identifiers.append(identifier)
        before_indices.append(
            before_order[left] if before_id == identifier else NULL_ID
        )
        after_indices.append(after_order[right] if after_id == identifier else NULL_ID)
        if before_id == identifier:
            left += 1
        if after_id == identifier:
            right += 1
    return Alignment(identifiers, before_indices, after_indices)
