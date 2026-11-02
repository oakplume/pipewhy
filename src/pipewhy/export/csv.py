"""Selected primary tables with checksum-bound, lossless JSON companions."""

import csv
from hashlib import sha256
from io import StringIO
import json
from typing import NamedTuple

from pipewhy.export.json import OUTPUT_SCHEMA_VERSION, QueryPage, _dump, json_result
from pipewhy.query import QUERY_SCHEMA_VERSION


class CsvExport(NamedTuple):
    text: str
    metadata: str


def csv_result(page: QueryPage) -> CsvExport:
    """Return both artifacts; callers must retain and verify their association.

    Related arrays, dictionaries and evidence remain in the companion. No source
    objects are traversed and no file is published by serialization alone.
    """
    metadata = json.loads(json_result(page))["result"]
    columns = metadata.pop("columns")
    headers = sorted(columns)
    stream = StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\r\n")
    writer.writerow(headers)
    writer.writerows(zip(*(columns[name] for name in headers), strict=True))
    text = stream.getvalue()
    return CsvExport(
        text,
        _dump(
            {
                "format": "pipewhy.csv-metadata",
                "version": OUTPUT_SCHEMA_VERSION,
                "query_schema_version": QUERY_SCHEMA_VERSION,
                "family": page.family,
                "primary": {
                    "encoding": "utf-8",
                    "line_ending": "CRLF",
                    "sha256": sha256(text.encode("utf-8")).hexdigest(),
                    "row_count": str(page.returned_count),
                    "columns": [
                        {
                            "name": name,
                            "dtype": (
                                "uint8"
                                if page.columns[name].format == "B"
                                else "uint64"
                            ),
                        }
                        for name in headers
                    ],
                },
                "result": metadata,
            }
        ),
    )
