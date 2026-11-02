"""Shared validation for canonical content identities and non-sentinel uint64 keys."""


def require_id(value: object, label: str) -> int:
    if type(value) is not int or not 0 <= value < 2**64 - 1:
        raise ValueError(f"{label} must be a non-sentinel uint64 ID")
    return value


def require_sha256(value: object, label: str) -> str:
    if (
        type(value) is not str
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError(f"{label} must be full lowercase SHA-256 hex")
    return value
