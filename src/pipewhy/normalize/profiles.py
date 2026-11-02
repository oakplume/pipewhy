"""Profile identities include every environment-dependent equivalence rule."""

from enum import StrEnum
from hashlib import sha256
import unicodedata

WIRE_VERSION = 1


class Profile(StrEnum):
    STRICT = "strict-v1"
    LOGICAL = "logical-v1"

    @property
    def descriptor(self) -> bytes:
        unicode_version = (
            unicodedata.unidata_version if self is Profile.LOGICAL else "none"
        )
        return (
            f"pipewhy.normalization\0wire={WIRE_VERSION}\0profile={self.value}"
            f"\0unicode={unicode_version}"
        ).encode("ascii")

    @property
    def identity(self) -> str:
        return sha256(self.descriptor).hexdigest()
