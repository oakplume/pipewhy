from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import struct

import pytest

from pipewhy.normalize.records import encode_record
from pipewhy.normalize.scalars import MISSING, encode_value

FIXTURE = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "normalization_v1.json").read_text(
        encoding="utf-8"
    )
)


def source_value(source):
    kind = source["type"]
    if kind == "missing":
        return MISSING
    if kind == "null":
        return None
    if kind == "bool" or kind == "text":
        return source["value"]
    if kind == "int":
        return int(source["value"])
    if kind == "float":
        return struct.unpack(">d", bytes.fromhex(source["bits"]))[0]
    if kind == "bytes":
        return bytes.fromhex(source["hex"])
    if kind == "decimal":
        return Decimal(source["value"])
    if kind == "timestamp":
        return datetime.fromisoformat(source["value"])
    raise ValueError(f"Unknown fixture input type: {kind}")


@pytest.mark.parametrize("case", FIXTURE["scalars"], ids=lambda case: case["name"])
def test_scalar_matches_portable_golden_words(case):
    encoded = encode_value(source_value(case["input"]), profile=case["profile"])
    assert int(encoded.kind) == case["kind"]
    assert encoded.words.tolist() == [int(word) for word in case["words"]]


@pytest.mark.parametrize("case", FIXTURE["records"], ids=lambda case: case["name"])
def test_record_matches_portable_golden_words(case):
    fields = [(identifier, source_value(value)) for identifier, value in case["fields"]]
    record = encode_record(fields, profile=case["profile"])
    assert record.words.tolist() == [int(word) for word in case["words"]]
