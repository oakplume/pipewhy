"""Visible captured labels without terminal controls or implicit Unicode folding."""

import json
import unicodedata


def safe_text(value: str) -> str:
    return "".join(
        (
            json.dumps(char, ensure_ascii=True)[1:-1]
            if unicodedata.category(char).startswith("C")
            else char
        )
        for char in value
    )


def display_label(value: str, *, ascii_only: bool = False) -> str:
    if type(value) is not str:
        raise TypeError("Display labels require captured strings")
    return (
        safe_text(json.dumps(value, ensure_ascii=ascii_only)[1:-1]) if value else '""'
    )
