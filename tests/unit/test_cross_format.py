import csv
from decimal import Decimal
from io import StringIO
import json

import pytest

from pipewhy.normalize.profiles import Profile
from pipewhy.normalize.records import encode_record


@pytest.mark.parametrize("profile", list(Profile))
def test_explicit_csv_schema_matches_typed_json(profile):
    document = json.loads(
        '{"identifier": 18446744073709551615, "amount": 1.00, "name": "café"}',
        parse_float=Decimal,
    )
    row = next(
        csv.DictReader(
            StringIO('name,amount,identifier\n"café",1.00,18446744073709551615\n')
        )
    )
    json_fields = [
        (0, document["identifier"]),
        (1, document["amount"]),
        (2, document["name"]),
    ]
    csv_fields = [
        (2, row["name"]),
        (1, Decimal(row["amount"])),
        (0, int(row["identifier"])),
    ]
    assert encode_record(json_fields, profile=profile) == encode_record(
        csv_fields, profile=profile
    )


@pytest.mark.parametrize("profile", list(Profile))
def test_csv_text_does_not_implicitly_become_json_number(profile):
    json_value = json.loads('{"value": 1}')["value"]
    csv_value = next(csv.DictReader(StringIO("value\n1\n")))["value"]
    assert encode_record([(0, json_value)], profile=profile) != encode_record(
        [(0, csv_value)], profile=profile
    )


def test_scale_and_unicode_equivalence_require_logical_profile():
    document = json.loads('{"amount": 1.00, "name": "é"}', parse_float=Decimal)
    row = next(csv.DictReader(StringIO("amount,name\n1.0,e\u0301\n")))
    json_fields = [(0, document["amount"]), (1, document["name"])]
    csv_fields = [(0, Decimal(row["amount"])), (1, row["name"])]
    assert encode_record(json_fields) != encode_record(csv_fields)
    assert encode_record(json_fields, profile=Profile.LOGICAL) == encode_record(
        csv_fields, profile=Profile.LOGICAL
    )


def test_equal_payload_does_not_make_profiles_interchangeable():
    strict = encode_record([(0, 42)])
    logical = encode_record([(0, 42)], profile=Profile.LOGICAL)
    assert strict.words == logical.words
    assert strict.profile_id != logical.profile_id
    assert strict != logical
