"""Domain-separated record framing with stable field association."""

from array import array
from collections.abc import Iterable
from operator import itemgetter
from typing import NamedTuple

from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.profiles import Profile, WIRE_VERSION
from pipewhy.normalize.scalars import encode_value


class EncodedRecord(NamedTuple):
    profile_id: str
    words: array[int]


def encode_record(
    fields: Iterable[tuple[int, object]], *, profile: Profile | str = Profile.STRICT
) -> EncodedRecord:
    profile = Profile(profile)
    ordered = list(fields)
    for identifier, _ in ordered:
        if type(identifier) is not int or not 0 <= identifier < NULL_ID:
            raise ValueError("Record field IDs must be non-sentinel uint64 integers")
    ordered.sort(key=itemgetter(0))
    words = array("Q", [WIRE_VERSION, 2, len(ordered)])
    previous = None
    for identifier, value in ordered:
        if identifier == previous:
            raise ValueError(f"Duplicate record field ID: {identifier}")
        previous = identifier
        encoded = encode_value(value, profile=profile)
        words.extend((identifier, encoded.kind, len(encoded.words)))
        words.extend(encoded.words)
    return EncodedRecord(profile.identity, words)
