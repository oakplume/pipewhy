"""C3 context framing and complete-record BLAKE2b reference contributions."""

from dataclasses import dataclass
from enum import StrEnum
from hashlib import blake2b, sha256
import struct

from pipewhy.model.identities import require_sha256
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.batches import validate_record_words
from pipewhy.normalize.records import EncodedRecord

ALGORITHM = "blake2b-sum256-v1"
ALGORITHM_DESCRIPTOR = (
    b"pipewhy.fingerprint\0blake2b-sum256-v1\0wire=1\0record=c2-v1"
    b"\0digest=32\0sum=mod2^256\0count=uint64\0ordered=global-position"
)
ALGORITHM_ID = sha256(ALGORITHM_DESCRIPTOR).hexdigest()


class Mode(StrEnum):
    MULTISET = "multiset"
    ORDERED = "ordered"


@dataclass(frozen=True)
class FingerprintContext:
    schema_id: str
    profile_id: str = Profile.STRICT.identity
    mode: Mode | str = Mode.MULTISET

    def __post_init__(self):
        object.__setattr__(self, "mode", Mode(self.mode))
        for identifier in (self.schema_id, self.profile_id):
            require_sha256(identifier, "Schema and profile IDs")

    @property
    def header(self) -> bytes:
        return (
            ALGORITHM_DESCRIPTOR
            + b"\0"
            + bytes.fromhex(self.profile_id)
            + bytes.fromhex(self.schema_id)
            + bytes([self.mode is Mode.ORDERED])
        )

    @property
    def identity(self) -> str:
        return sha256(self.header).hexdigest()


def _record_words(record: EncodedRecord, context: FingerprintContext) -> memoryview:
    if record.profile_id != context.profile_id:
        raise ValueError(
            "Record and fingerprint normalization profiles are incompatible"
        )
    return validate_record_words(record.words)


def record_contribution(
    record: EncodedRecord, context: FingerprintContext, *, position: int | None = None
) -> int:
    """Return a uint256 contribution; ordered callers supply the original global offset."""
    if context.mode is Mode.ORDERED:
        if type(position) is not int or not 0 <= position < NULL_ID:
            raise ValueError("Ordered position must be a non-sentinel uint64 integer")
    elif position is not None:
        raise ValueError("Multiset contributions do not accept positions")
    words = _record_words(record, context)
    digest = blake2b(digest_size=32, person=b"PipeWhyRecordV1")
    digest.update(context.header)
    if position is not None:
        digest.update(struct.pack("<Q", position))
    for word in words:
        digest.update(struct.pack("<Q", word))
    return int.from_bytes(digest.digest(), "little")
