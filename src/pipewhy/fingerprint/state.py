"""Counted uint256 accumulation and adjacent ordered-range composition."""

from array import array
from collections.abc import Buffer, Iterable
from dataclasses import dataclass

from pipewhy.fingerprint.records import FingerprintContext, Mode, record_contribution
from pipewhy.model.arrays import IntegerView
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.records import EncodedRecord

MODULUS = 2**256


@dataclass(frozen=True)
class FingerprintState:
    context: FingerprintContext
    start: int
    count: int
    total: int

    def __post_init__(self):
        if type(self.start) is not int or not 0 <= self.start <= NULL_ID:
            raise ValueError("Fingerprint start must be uint64")
        if type(self.count) is not int or self.count < 0:
            raise ValueError("Fingerprint count must be a nonnegative integer")
        if self.count > NULL_ID:
            raise OverflowError("Fingerprint count exceeds uint64")
        if type(self.total) is not int or not 0 <= self.total < MODULUS:
            raise ValueError("Fingerprint total must be uint256")
        if self.context.mode is Mode.MULTISET:
            if self.start != NULL_ID:
                raise ValueError("Multiset start must use the uint64 sentinel")
        elif self.start + self.count > NULL_ID:
            raise OverflowError("Ordered fingerprint range exceeds uint64")
        if self.count == 0 and self.total != 0:
            raise ValueError("Empty fingerprint must have a zero sum")

    @classmethod
    def empty(cls, context: FingerprintContext, *, start: int = 0) -> FingerprintState:
        if context.mode is Mode.MULTISET:
            if type(start) is not int or start != 0:
                raise ValueError("Multiset empty state does not accept a start offset")
            start = NULL_ID
        return cls(context, start, 0, 0)

    @property
    def words(self) -> array[int]:
        return array(
            "Q",
            [
                1,
                int(self.context.mode is Mode.ORDERED),
                self.start,
                self.count,
                *(self.total >> shift & NULL_ID for shift in range(0, 256, 64)),
            ],
        )

    @classmethod
    def from_words(
        cls, context: FingerprintContext, source: Buffer
    ) -> FingerprintState:
        view = IntegerView(source)
        if view.dtype != "uint64" or view.length != 8:
            raise ValueError(
                "Fingerprint wire state requires exactly eight uint64 words"
            )
        words = view.buffer
        if words[0] != 1 or words[1] not in (0, 1):
            raise ValueError("Unsupported fingerprint state version or mode")
        if words[1] != int(context.mode is Mode.ORDERED):
            raise ValueError("Fingerprint wire mode is incompatible with its context")
        total = sum(word << (64 * index) for index, word in enumerate(words[4:]))
        return cls(context, words[2], words[3], total)

    def add(self, record: EncodedRecord) -> FingerprintState:
        if self.count == NULL_ID or (
            self.context.mode is Mode.ORDERED and self.start + self.count == NULL_ID
        ):
            raise OverflowError("Fingerprint count or ordered range exceeds uint64")
        position = (
            self.start + self.count if self.context.mode is Mode.ORDERED else None
        )
        contribution = record_contribution(record, self.context, position=position)
        return FingerprintState(
            self.context,
            self.start,
            self.count + 1,
            (self.total + contribution) % MODULUS,
        )

    def _merge_count(self, other: FingerprintState) -> int:
        if self.context != other.context:
            raise ValueError("Fingerprint contexts are incompatible")
        if self.context.mode is Mode.ORDERED and self.start + self.count != other.start:
            raise ValueError("Ordered fingerprint ranges must be adjacent")
        count = self.count + other.count
        if count > NULL_ID:
            raise OverflowError("Fingerprint count exceeds uint64")
        return count

    def merge(self, other: FingerprintState) -> FingerprintState:
        count = self._merge_count(other)
        return FingerprintState(
            self.context,
            self.start,
            count,
            (self.total + other.total) % MODULUS,
        )

    def remove(self, known_members: FingerprintState) -> FingerprintState:
        """Subtract a caller-known contained multiset or original-position ordered suffix."""
        if self.context != known_members.context:
            raise ValueError("Fingerprint contexts are incompatible")
        if known_members.count > self.count:
            raise ValueError("Fingerprint removal would underflow the record count")
        if self.context.mode is Mode.ORDERED and (
            known_members.start < self.start
            or known_members.start + known_members.count != self.start + self.count
        ):
            raise ValueError("Ordered removal requires the original contiguous suffix")
        return FingerprintState(
            self.context,
            self.start,
            self.count - known_members.count,
            (self.total - known_members.total) % MODULUS,
        )


def fingerprint(
    records: Iterable[EncodedRecord], context: FingerprintContext, *, start: int = 0
) -> FingerprintState:
    state = FingerprintState.empty(context, start=start)
    for record in records:
        state = state.add(record)
    return state
