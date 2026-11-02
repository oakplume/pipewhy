from hashlib import sha256

import pytest

from pipewhy.normalize import Profile
from pipewhy.normalize import profiles


def test_strict_descriptor_is_fixed_and_versioned():
    expected = b"pipewhy.normalization\x00wire=1\x00profile=strict-v1\x00unicode=none"
    assert Profile.STRICT.descriptor == expected
    assert Profile.STRICT.identity == sha256(expected).hexdigest()


def test_profile_names_and_identities_are_distinct():
    assert Profile("strict-v1") is Profile.STRICT
    assert Profile("logical-v1") is Profile.LOGICAL
    assert Profile.STRICT.identity != Profile.LOGICAL.identity
    assert len(Profile.LOGICAL.identity) == 64


def test_logical_identity_changes_with_unicode_database(monkeypatch):
    before = Profile.LOGICAL.identity
    strict = Profile.STRICT.identity
    monkeypatch.setattr(profiles.unicodedata, "unidata_version", "future-version")
    assert Profile.LOGICAL.identity != before
    assert Profile.STRICT.identity == strict


@pytest.mark.parametrize("name", ["strict", "latest", "logical-v2", "STRICT-V1"])
def test_unknown_profiles_cannot_silently_fall_back(name):
    with pytest.raises(ValueError):
        Profile(name)
