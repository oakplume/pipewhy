"""The shared local/Enron C5 capture array envelope."""

from array import array
from collections.abc import Buffer, Mapping

from pipewhy.adapters.contracts import Discovery, LineageResult
from pipewhy.adapters.enron import SourceManifest
from pipewhy.adapters.enron.source import CAPTURE_FORMAT as ENRON_CAPTURE_FORMAT
from pipewhy.normalize.profiles import Profile
from pipewhy.formats.csv_schema import CsvSchema
from pipewhy.formats.tsv_schema import TsvSchema
from pipewhy.formats.jsonl_schema import JsonlSchema
from pipewhy.formats.json_schema import JsonDocumentSchema
from pipewhy.formats.parquet_schema import ParquetSchema
from pipewhy.formats.orc_schema import OrcSchema
from pipewhy.formats.pandas_schema import PandasSchema, PandasSeriesSchema
from pipewhy.formats.dask_schema import DaskSchema, DaskArraySchema
from pipewhy.formats.polars_schema import PolarsSchema
from pipewhy.formats.numpy_schema import NumpySchema, NumpyStructuredSchema
from pipewhy.formats.xml_schema import XmlSchema
from pipewhy.formats.avro_schema import AvroSchema
from pipewhy.snapshots.manifest import canonical_json, decode_json

CAPTURE_FORMAT = "pipewhy.local-capture"
CAPTURE_VERSION = 1
CSV_CAPTURE_FORMAT = "pipewhy.csv-capture"
TSV_CAPTURE_FORMAT = "pipewhy.tsv-capture"
JSONL_CAPTURE_FORMAT = "pipewhy.jsonl-capture"
JSON_DOCUMENT_CAPTURE_FORMAT = "pipewhy.json-document-capture"
PARQUET_CAPTURE_FORMAT = "pipewhy.parquet-capture"
NUMPY_STRUCTURED_CAPTURE_FORMAT = "pipewhy.numpy-structured-capture"
NUMPY_CAPTURE_FORMAT = "pipewhy.numpy-capture"
POLARS_CAPTURE_FORMAT = "pipewhy.polars-capture"
PANDAS_SERIES_CAPTURE_FORMAT = "pipewhy.pandas-series-capture"
DASK_ARRAY_CAPTURE_FORMAT = "pipewhy.dask-array-capture"
DASK_CAPTURE_FORMAT = "pipewhy.dask-capture"
PANDAS_CAPTURE_FORMAT = "pipewhy.pandas-capture"
ORC_CAPTURE_FORMAT = "pipewhy.orc-capture"
XML_CAPTURE_FORMAT = "pipewhy.xml-capture"
AVRO_CAPTURE_FORMAT = "pipewhy.avro-capture"


def capture_arrays(
    *,
    artifacts: Mapping[str, Buffer],
    observations: Mapping[str, Buffer],
    records: Mapping[str, Buffer],
    discovery: Discovery,
    lineage: LineageResult,
    backend: str,
    profile: Profile,
    source_manifest: SourceManifest | None = None,
    csv_schema: CsvSchema | None = None,
    tsv_schema: TsvSchema | None = None,
    jsonl_schema: JsonlSchema | None = None,
    json_document_schema: JsonDocumentSchema | None = None,
    parquet_schema: ParquetSchema | None = None,
    orc_schema: OrcSchema | None = None,
    pandas_schema: PandasSchema | None = None,
    dask_schema: DaskSchema | None = None,
    dask_array_schema: DaskArraySchema | None = None,
    pandas_series_schema: PandasSeriesSchema | None = None,
    polars_schema: PolarsSchema | None = None,
    numpy_schema: NumpySchema | None = None,
    numpy_structured_schema: NumpyStructuredSchema | None = None,
    xml_schema: XmlSchema | None = None,
    avro_schema: AvroSchema | None = None,
) -> dict[str, Buffer]:
    if (
        sum(
            value is not None
            for value in (
                source_manifest,
                csv_schema,
                tsv_schema,
                jsonl_schema,
                json_document_schema,
                parquet_schema,
                orc_schema,
                pandas_schema,
                dask_schema,
                dask_array_schema,
                pandas_series_schema,
                polars_schema,
                numpy_schema,
                numpy_structured_schema,
                xml_schema,
                avro_schema,
            )
        )
        > 1
    ):
        raise ValueError("Capture cannot have multiple source descriptors")
    capture_format = CAPTURE_FORMAT
    source_details: dict[str, object] = {}
    if source_manifest is not None:
        capture_format = ENRON_CAPTURE_FORMAT
        source_details = {"source_manifest": decode_json(source_manifest.to_bytes())}
    elif csv_schema is not None:
        capture_format = CSV_CAPTURE_FORMAT
        source_details = {"csv_schema": csv_schema.descriptor}
    elif tsv_schema is not None:
        capture_format = TSV_CAPTURE_FORMAT
        source_details = {"tsv_schema": tsv_schema.descriptor}
    elif jsonl_schema is not None:
        capture_format = JSONL_CAPTURE_FORMAT
        source_details = {"jsonl_schema": jsonl_schema.descriptor}
    elif json_document_schema is not None:
        capture_format = JSON_DOCUMENT_CAPTURE_FORMAT
        source_details = {"json_document_schema": json_document_schema.descriptor}
    elif parquet_schema is not None:
        capture_format = PARQUET_CAPTURE_FORMAT
        source_details = {"parquet_schema": parquet_schema.descriptor}
    elif numpy_structured_schema is not None:
        capture_format = NUMPY_STRUCTURED_CAPTURE_FORMAT
        source_details = {"numpy_structured_schema": numpy_structured_schema.descriptor}
    elif numpy_schema is not None:
        capture_format = NUMPY_CAPTURE_FORMAT
        source_details = {"numpy_schema": numpy_schema.descriptor}
    elif polars_schema is not None:
        capture_format = POLARS_CAPTURE_FORMAT
        source_details = {"polars_schema": polars_schema.descriptor}
    elif pandas_series_schema is not None:
        capture_format = PANDAS_SERIES_CAPTURE_FORMAT
        source_details = {"pandas_series_schema": pandas_series_schema.descriptor}
    elif dask_array_schema is not None:
        capture_format = DASK_ARRAY_CAPTURE_FORMAT
        source_details = {"dask_array_schema": dask_array_schema.descriptor}
    elif dask_schema is not None:
        capture_format = DASK_CAPTURE_FORMAT
        source_details = {"dask_schema": dask_schema.descriptor}
    elif pandas_schema is not None:
        capture_format = PANDAS_CAPTURE_FORMAT
        source_details = {"pandas_schema": pandas_schema.descriptor}
    elif orc_schema is not None:
        capture_format = ORC_CAPTURE_FORMAT
        source_details = {"orc_schema": orc_schema.descriptor}
    elif xml_schema is not None:
        capture_format = XML_CAPTURE_FORMAT
        source_details = {"xml_schema": xml_schema.descriptor}
    elif avro_schema is not None:
        capture_format = AVRO_CAPTURE_FORMAT
        source_details = {"avro_schema": avro_schema.descriptor}
    if source_details:
        source_details["lineage_failures"] = list(lineage.failures)
    arrays = {"c1_" + name: values for name, values in artifacts.items()}
    arrays.update({"c6_" + name: values for name, values in observations.items()})
    arrays.update({"record_" + name: values for name, values in records.items()})
    arrays.update({"lineage_" + name: values for name, values in lineage.edges.items()})
    arrays.update(
        zip(
            ("names_payload", "names_offsets", "names_lengths"),
            discovery.labels,
            strict=True,
        )
    )
    arrays["discovery_complete"] = array("B", [int(discovery.coverage == "COMPLETE")])
    arrays["capture_metadata"] = canonical_json(
        {
            "format": capture_format,
            "version": CAPTURE_VERSION,
            "backend": backend,
            "normalization_descriptor": profile.descriptor.decode("ascii"),
            "observation_resolution": "dataset",
            "lineage_coverage": lineage.coverage,
            **source_details,
        }
    )
    arrays["declarations"] = canonical_json(
        {
            "evidence": decode_json(lineage.evidence),
            "transforms": decode_json(lineage.transforms),
        }
    )
    return arrays
