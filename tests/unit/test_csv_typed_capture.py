from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256

import pytest

from pipewhy.adapters.csv import CsvSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.compare import Status, compare
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import CsvField, CsvLimits, CsvSchema
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


@pytest.mark.parametrize("profile", list(Profile))
def test_typed_values_and_nulls_are_preserved_through_capture(tmp_path, profile):
    path = tmp_path / "types.csv"
    data = b'text,bool,integer,decimal,float,time,optional\n"line 1\nline 2",true,-128,1.20,-0.0,2024-01-02T03:04:05Z,NULL\n'
    path.write_bytes(data)
    schema = CsvSchema(
        (
            CsvField(7, "text", "text"),
            CsvField(3, "bool", "boolean"),
            CsvField(0, "integer", "int8"),
            CsvField(5, "decimal", "decimal"),
            CsvField(9, "float", "float64"),
            CsvField(4, "time", "timestamp"),
            CsvField(6, "optional", "text", True, ("NULL",)),
        )
    )
    source = CsvSource(
        "types", path, schema, CsvLimits(4096, 1024, 256, 16, 2, 1024, 100)
    )
    store = LocalSnapshotStore(tmp_path / "store")
    snapshot = scan_source(
        source, store, sha256(data).hexdigest(), profile=profile, retain="value"
    )
    path.unlink()
    bundle = load_capture(store.open(snapshot.metadata.snapshot_id))
    expected = encode_record(
        [
            (7, "line 1\nline 2"),
            (3, True),
            (0, -128),
            (5, Decimal("1.20")),
            (9, -0.0),
            (4, datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
            (6, None),
        ],
        profile=profile,
    )
    context = FingerprintContext(schema.identity, profile.identity, Mode.MULTISET)
    assert bundle.observations._state(bundle.observations._position(1)) == fingerprint(
        [expected], context
    )
    assert bundle.retained(1) is not None


def test_decimal_representation_changes_follow_selected_profile(tmp_path):
    path = tmp_path / "decimals.csv"
    schema = CsvSchema((CsvField(0, "amount", "decimal"),))
    source = CsvSource(
        "decimal", path, schema, CsvLimits(4096, 1024, 256, 16, 2, 1024, 100)
    )
    store = LocalSnapshotStore(tmp_path / "store")

    def capture(value, profile):
        payload = f"amount\n{value}\n".encode()
        path.write_bytes(payload)
        return load_capture(
            scan_source(source, store, sha256(payload).hexdigest(), profile=profile)
        )

    strict_a, strict_b = capture("1.20", Profile.STRICT), capture("1.2", Profile.STRICT)
    logical_a, logical_b = capture("1.20", Profile.LOGICAL), capture(
        "1.2", Profile.LOGICAL
    )
    assert (
        compare(strict_a.observations, strict_b.observations).overall is Status.CHANGED
    )
    assert (
        compare(logical_a.observations, logical_b.observations).overall is Status.SAME
    )
