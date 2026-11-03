from dataclasses import replace
from typing import cast

import numpy as np
import pytest

from pipewhy.adapters.numpy import NumpyStructuredAdapter, NumpyStructuredSource
from pipewhy.cli.bundle import load_capture
from pipewhy.cli.capture import scan_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.formats import (
    NumpyLimits,
    NumpyStructuredField,
    NumpyStructuredSchema,
    numpy_structured_source_version,
    read_numpy_structured_batches,
)
from pipewhy.formats.numpy_reader import NumpyReadError
from pipewhy.normalize.batches import batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.snapshots import LocalSnapshotStore


def schema():
    return NumpyStructuredSchema(
        (
            NumpyStructuredField(3, "id", "int64", "little"),
            NumpyStructuredField(7, "amount", "float64", "big"),
            NumpyStructuredField(9, "active", "bool", "not-applicable"),
        )
    )


def values():
    return np.array(
        [(-1, -0.0, True), (2, 3.5, False), (4, 6.0, True)],
        dtype=[("id", "<i8"), ("amount", ">f8"), ("active", "?")],
    )


def limits():
    return NumpyLimits(10, 4, 10000, 1, 1000)


def records(batches):
    result = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        result.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    return result


@pytest.mark.parametrize("profile", list(Profile))
def test_packed_mixed_endian_strided_records_and_capture(tmp_path, profile):
    data = values()[::2]
    version = numpy_structured_source_version(data, schema=schema(), limits=limits())
    expected_rows = [[(3, -1), (7, -0.0), (9, True)], [(3, 4), (7, 6.0), (9, True)]]
    batches = read_numpy_structured_batches(
        data, sha256_hex=version, schema=schema(), limits=limits(), profile=profile
    )
    assert records(batches) == [
        tuple(encode_record(row, profile=profile).words) for row in expected_rows
    ]
    assert len(batches) == 2
    store = LocalSnapshotStore(tmp_path / "store")
    source = NumpyStructuredSource("events", data, schema(), limits())
    assert NumpyStructuredAdapter(source).capabilities().scalar_types == (
        "int64",
        "float64",
        "bool",
    )
    snap = scan_source(source, store, version, profile=profile, retain="value")
    data[0]["id"] = 99
    observation = load_capture(store.open(snap.metadata.snapshot_id)).observations
    context = FingerprintContext(schema().identity, profile.identity, Mode.MULTISET)
    assert observation._state(observation._position(1)) == fingerprint(
        [encode_record(row, profile=profile) for row in expected_rows], context
    )
    assert snap.metadata.coverage == "COMPLETE"


def test_descriptor_identity_and_schema_validation():
    original = schema()
    assert NumpyStructuredSchema.from_descriptor(original.descriptor) == original
    assert (
        NumpyStructuredSchema(tuple(reversed(original.fields))).identity
        != original.identity
    )
    for value in (
        None,
        {},
        {**original.descriptor, "layout": "other"},
        {**original.descriptor, "fields": [None]},
        {**original.descriptor, "fields": [{"id": 1}]},
    ):
        with pytest.raises(ValueError):
            NumpyStructuredSchema.from_descriptor(value)
    with pytest.raises(ValueError):
        NumpyStructuredSchema(())
    with pytest.raises(ValueError):
        NumpyStructuredSchema((original.fields[0], original.fields[0]))
    with pytest.raises(ValueError):
        NumpyStructuredField(1, "", "int64", "little")
    with pytest.raises(ValueError):
        NumpyStructuredField(1, "a", "object", "little")


@pytest.mark.parametrize(
    "dtype",
    [
        np.dtype(
            {
                "names": ["id", "amount", "active"],
                "formats": ["<i8", ">f8", "?"],
                "offsets": [0, 16, 24],
                "itemsize": 25,
            }
        ),
        np.dtype([(("title", "id"), "<i8"), ("amount", ">f8"), ("active", "?")]),
        np.dtype([("id", "<i8"), ("amount", ">f8"), ("active", "?")], align=True),
        np.dtype([("id", "O"), ("amount", ">f8"), ("active", "?")]),
        np.dtype(
            [("id", "<i8"), ("amount", ">f8"), ("active", "?")],
            metadata={"extra": "value"},
        ),
    ],
)
def test_rejects_padded_titled_aligned_object_and_metadata(dtype):
    source = np.zeros(1, dtype=dtype)
    with pytest.raises(NumpyReadError, match="DTYPE_UNSUPPORTED"):
        numpy_structured_source_version(source, schema=schema(), limits=limits())


def test_limits_shape_names_stale_version_and_empty():
    data = values()
    version = numpy_structured_source_version(data, schema=schema(), limits=limits())
    for bounded, reason in [
        (replace(limits(), rows=1), "SOURCE_LIMIT"),
        (replace(limits(), columns=1), "SOURCE_LIMIT"),
        (replace(limits(), staged_bytes=1), "STAGING_LIMIT"),
        (replace(limits(), batch_words=1), "RECORD_WORD_LIMIT"),
    ]:
        with pytest.raises(NumpyReadError, match=reason):
            numpy_structured_source_version(data, schema=schema(), limits=bounded)
    with pytest.raises(NumpyReadError, match="SCHEMA_MISMATCH"):
        numpy_structured_source_version(
            data.reshape((3, 1)), schema=schema(), limits=limits()
        )
    with pytest.raises(NumpyReadError, match="SCHEMA_MISMATCH"):
        numpy_structured_source_version(
            data,
            schema=NumpyStructuredSchema(tuple(reversed(schema().fields))),
            limits=limits(),
        )
    data[0]["id"] = 42
    with pytest.raises(NumpyReadError, match="VERSION_MISMATCH"):
        read_numpy_structured_batches(
            data, sha256_hex=version, schema=schema(), limits=limits()
        )
    empty = data[:0]
    version = numpy_structured_source_version(empty, schema=schema(), limits=limits())
    assert (
        read_numpy_structured_batches(
            empty, sha256_hex=version, schema=schema(), limits=limits()
        )
        == ()
    )


def test_rejects_invalid_contract_and_hash():
    with pytest.raises(TypeError):
        numpy_structured_source_version(
            values(), schema=cast(NumpyStructuredSchema, object()), limits=limits()
        )
    with pytest.raises(TypeError):
        read_numpy_structured_batches(
            values(),
            sha256_hex="0" * 64,
            schema=schema(),
            limits=cast(NumpyLimits, object()),
        )
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        read_numpy_structured_batches(
            values(), sha256_hex="bad", schema=schema(), limits=limits()
        )


def test_changed_source_yields_unavailable_snapshot(tmp_path):
    data = values()
    version = numpy_structured_source_version(data, schema=schema(), limits=limits())
    data[0]["id"] = 15
    store = LocalSnapshotStore(tmp_path / "store")
    snap = scan_source(
        NumpyStructuredSource("events", data, schema(), limits()),
        store,
        version,
        retain="value",
    )
    assert snap.metadata.coverage == "UNAVAILABLE"
    assert snap.metadata.failures == ("1:NUMPY_SOURCE_VERSION_MISMATCH",)
    assert not snap.arrays["record_words"]
    assert load_capture(snap).retained(1) is None


@pytest.mark.parametrize("operation", ["version", "read"])
def test_mutation_between_observations_fails(monkeypatch, operation):
    from pipewhy.formats import numpy_reader

    data = values()
    version = numpy_structured_source_version(data, schema=schema(), limits=limits())
    original = numpy_reader._observe
    calls = 0

    def mutate(*args, **kwargs):
        nonlocal calls
        result = original(*args, **kwargs)
        calls += 1
        if calls == 1:
            data[0]["id"] = 55
        return result

    monkeypatch.setattr(numpy_reader, "_observe", mutate)
    with pytest.raises(NumpyReadError, match="SOURCE_CHANGED"):
        if operation == "version":
            numpy_structured_source_version(data, schema=schema(), limits=limits())
        else:
            read_numpy_structured_batches(
                data, sha256_hex=version, schema=schema(), limits=limits()
            )


def test_adapter_and_field_rejections():
    data = values()
    source = NumpyStructuredSource("events", data, schema(), limits())
    adapter = NumpyStructuredAdapter(source)
    assert source.kind == "numpy-structured"
    assert adapter.discover().namespace == "pipewhy.numpy-structured.v1:events"
    assert adapter.lineage().failures
    version = numpy_structured_source_version(data, schema=schema(), limits=limits())
    assert len(list(adapter.read(1, version, batch_size=1))) == 3
    with pytest.raises(ValueError):
        NumpyStructuredAdapter(cast(NumpyStructuredSource, object()))
    with pytest.raises(ValueError):
        replace(source, source_id="../bad")
    with pytest.raises(ValueError):
        replace(source, schema=cast(NumpyStructuredSchema, object()))
    with pytest.raises(ValueError):
        NumpyStructuredSchema(
            (schema().fields[0], replace(schema().fields[1], name="id"))
        )
    with pytest.raises(UnicodeEncodeError):
        NumpyStructuredField(0, "\ud800", "int64", "little")


def test_rejects_noncanonical_structured_boolean_bytes():
    data = values()
    data["active"].view(np.uint8)[0] = 2
    with pytest.raises(NumpyReadError, match="NUMPY_VALUE_INVALID"):
        numpy_structured_source_version(data, schema=schema(), limits=limits())
