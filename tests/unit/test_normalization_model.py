from array import array

import pytest

from pipewhy.model.tables import (
    validate_columns,
    validate_payloads,
    validate_relationships,
)
from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING, encode_value


@pytest.mark.parametrize("profile", list(Profile))
def test_c2_scalar_payloads_cross_c1_boundaries_without_losing_field_association(
    profile,
):
    fields = [(0, "ab"), (5, 1), (8, MISSING), (9, None)]
    columns = {
        "value_id": array("Q", range(4)),
        "artifact_id": array("Q", [0] * 4),
        "field_id": array("Q", [field for field, _ in fields]),
        "type_id": array("B"),
        "payload_offset": array("Q"),
        "payload_length": array("Q"),
        "payload_words": array("Q"),
        "validity_bitmap": array("Q", [0b0011]),
    }
    for _, value in fields:
        encoded = encode_value(value, profile=profile)
        columns["type_id"].append(encoded.kind)
        columns["payload_offset"].append(len(columns["payload_words"]))
        columns["payload_length"].append(len(encoded.words))
        columns["payload_words"].extend(encoded.words)

    views = validate_columns("values", columns)
    validate_relationships(
        "values",
        columns,
        reference_ids={
            "artifact_ids": array("Q", [0]),
            "field_ids": array("Q", [0, 5, 8, 9]),
        },
    )
    validate_payloads("values", columns)
    assert views["payload_words"].buffer.tolist() == [2, 25185, 1]
    assert views["type_id"].buffer.tolist() == [6, 4, 0, 1]

    reconstructed = array("Q", [1, 2, 4])
    for row in range(views["value_id"].length):
        offset = columns["payload_offset"][row]
        length = columns["payload_length"][row]
        reconstructed.extend(
            (columns["field_id"][row], columns["type_id"][row], length)
        )
        reconstructed.extend(columns["payload_words"][offset : offset + length])
    record = encode_record(fields, profile=profile)
    assert reconstructed.tolist() == [
        1,
        2,
        4,
        0,
        6,
        2,
        2,
        25185,
        5,
        4,
        1,
        1,
        8,
        0,
        0,
        9,
        1,
        0,
    ]
    assert record.words == reconstructed
    assert record.profile_id == profile.identity
