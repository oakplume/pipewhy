"""Reopen the versioned local capture using captured payloads alone."""

from array import array
from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from hashlib import sha256
from pipewhy.adapters.local.source import _word
from pipewhy.adapters.enron import SourceManifest
from pipewhy.adapters.single_dataset import valid_source_id
from pipewhy.adapters.enron.reader import RECORD_SCHEMA_ID as ENRON_RECORD_SCHEMA_ID
from pipewhy.adapters.enron.source import (
    CAPTURE_FORMAT as ENRON_CAPTURE_FORMAT,
    NAMESPACE as ENRON_NAMESPACE,
    LINEAGE_FAILURE,
)

from pipewhy.cli.capture import CAPTURE_FORMAT, CAPTURE_VERSION, LOCAL_RECORD_SCHEMA_ID
from pipewhy.formats import (
    AvroSchema,
    CsvSchema,
    TsvSchema,
    JsonlSchema,
    JsonDocumentSchema,
    ParquetSchema,
    OrcSchema,
    PandasSchema,
    DaskSchema,
    DaskArraySchema,
    PandasSeriesSchema,
    NumpySchema,
    NumpyStructuredSchema,
    PolarsSchema,
    XmlSchema,
)
from pipewhy.model.identities import require_sha256
from pipewhy.snapshots.capture import (
    CSV_CAPTURE_FORMAT,
    TSV_CAPTURE_FORMAT,
    JSONL_CAPTURE_FORMAT,
    JSON_DOCUMENT_CAPTURE_FORMAT,
    PARQUET_CAPTURE_FORMAT,
    ORC_CAPTURE_FORMAT,
    PANDAS_CAPTURE_FORMAT,
    DASK_CAPTURE_FORMAT,
    DASK_ARRAY_CAPTURE_FORMAT,
    PANDAS_SERIES_CAPTURE_FORMAT,
    NUMPY_CAPTURE_FORMAT,
    NUMPY_STRUCTURED_CAPTURE_FORMAT,
    POLARS_CAPTURE_FORMAT,
    XML_CAPTURE_FORMAT,
    AVRO_CAPTURE_FORMAT,
)
from pipewhy.compare import ArtifactObservations, ComparisonContext
from pipewhy.compare.observations import ROW_COLUMNS
from pipewhy.lineage import (
    Evidence,
    EvidenceKind,
    LineageContext,
    LineageGraph,
    LineageIndex,
)
from pipewhy.lineage.retained import RetainedRecords
from pipewhy.lineage.transforms import TransformRule
from pipewhy.model.arrays import IntegerView
from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID, TABLE_SCHEMAS
from pipewhy.normalize.batches import RecordBatch, batch_views, uint64_words
from pipewhy.query import ArtifactCatalog
from pipewhy.query.paging import content_identity
from pipewhy.snapshots.manifest import _fields, canonical_json, decode_json
from pipewhy.snapshots.store import Snapshot

_FORMAT_CAPTURES = {
    DASK_ARRAY_CAPTURE_FORMAT: (
        "Dask Array",
        "dask_array_schema",
        DaskArraySchema,
        "pipewhy.dask-array.v1:",
    ),
    DASK_CAPTURE_FORMAT: ("Dask", "dask_schema", DaskSchema, "pipewhy.dask.v1:"),
    NUMPY_STRUCTURED_CAPTURE_FORMAT: (
        "NumPy structured",
        "numpy_structured_schema",
        NumpyStructuredSchema,
        "pipewhy.numpy-structured.v1:",
    ),
    PANDAS_SERIES_CAPTURE_FORMAT: (
        "pandas Series",
        "pandas_series_schema",
        PandasSeriesSchema,
        "pipewhy.pandas-series.v1:",
    ),
    POLARS_CAPTURE_FORMAT: (
        "Polars",
        "polars_schema",
        PolarsSchema,
        "pipewhy.polars.v1:",
    ),
    NUMPY_CAPTURE_FORMAT: ("NumPy", "numpy_schema", NumpySchema, "pipewhy.numpy.v1:"),
    PANDAS_CAPTURE_FORMAT: (
        "pandas",
        "pandas_schema",
        PandasSchema,
        "pipewhy.pandas.v1:",
    ),
    XML_CAPTURE_FORMAT: ("XML", "xml_schema", XmlSchema, "pipewhy.xml.v1:"),
    ORC_CAPTURE_FORMAT: ("ORC", "orc_schema", OrcSchema, "pipewhy.orc.v1:"),
    AVRO_CAPTURE_FORMAT: ("Avro", "avro_schema", AvroSchema, "pipewhy.avro.v1:"),
    CSV_CAPTURE_FORMAT: ("CSV", "csv_schema", CsvSchema, "pipewhy.csv.v1:"),
    TSV_CAPTURE_FORMAT: ("TSV", "tsv_schema", TsvSchema, "pipewhy.tsv.v1:"),
    JSONL_CAPTURE_FORMAT: (
        "JSON Lines",
        "jsonl_schema",
        JsonlSchema,
        "pipewhy.jsonl.v1:",
    ),
    JSON_DOCUMENT_CAPTURE_FORMAT: (
        "JSON document",
        "json_document_schema",
        JsonDocumentSchema,
        "pipewhy.json-document.v1:",
    ),
    PARQUET_CAPTURE_FORMAT: (
        "Parquet",
        "parquet_schema",
        ParquetSchema,
        "pipewhy.parquet.v1:",
    ),
}


@dataclass(frozen=True)
class CapturedBundle:
    snapshot: Snapshot
    catalog: ArtifactCatalog
    observations: ArtifactObservations
    index: LineageIndex
    evidence: tuple[Evidence, ...]
    transforms: tuple[TransformRule, ...]
    backend: str
    normalization_descriptor: str

    def retained(self, artifact_id: int) -> RetainedRecords | None:
        require_id(artifact_id, "Retained artifact")
        if self.snapshot.metadata.resolution != "value":
            return None
        row = self.observations._position(artifact_id)
        columns = self.observations.columns
        if row == NULL_ID or columns["observation_status"][row] != 1:
            return None
        arrays = self.snapshot.arrays
        owners = arrays["record_artifact_id"]
        start, stop = bisect_left(owners, artifact_id), bisect_right(
            owners, artifact_id
        )
        return RetainedRecords(
            self.snapshot.metadata,
            artifact_id,
            columns["observation_id"][row],
            RecordBatch(
                self.snapshot.metadata.context.profile_id,
                arrays["record_words"],
                arrays["record_offsets"][start:stop],
                arrays["record_lengths"][start:stop],
            ),
        )


def _json_array(source, label):
    if IntegerView(source).dtype != "uint8":
        raise TypeError(f"Captured {label} requires UTF8 bytes")
    return decode_json(bytes(source))


def _declarations(document):
    _fields(document, {"evidence", "transforms"}, "captured declarations")
    for name in ("evidence", "transforms"):
        if type(document[name]) is not list:
            raise ValueError("Captured declarations require evidence/transform lists")
    for entry in document["evidence"]:
        _fields(entry, {"evidence_id", "kind", "description"}, "captured evidence")
        require_id(_word(entry["evidence_id"]), "Evidence ID")
        if entry["kind"] not in ("declared-copy", "declared-transform"):
            raise ValueError("Unsupported captured evidence kind")
        if type(entry["description"]) is not str or not entry["description"]:
            raise ValueError("Captured evidence requires a description")
    for entry in document["transforms"]:
        _fields(
            entry,
            {
                "transform_id",
                "name",
                "source_unit",
                "target_unit",
                "key_field_id",
                "amount_field_id",
                "integer_factor",
                "invariant",
            },
            "captured transform",
        )
        if type(entry["invariant"]) is not str or not entry["invariant"]:
            raise ValueError("Captured transform requires an invariant")
    return document


def _retention(snapshot, observations):
    arrays, metadata = snapshot.arrays, snapshot.metadata
    words, offsets, lengths = batch_views(
        arrays["record_words"], arrays["record_offsets"], arrays["record_lengths"]
    )
    owners = uint64_words(arrays["record_artifact_id"])
    if metadata.resolution == "dataset":
        if any(len(value) for value in (words, offsets, lengths, owners)):
            raise ValueError(
                "Dataset-only capture contains unadvertised retained records"
            )
        return
    if (
        metadata.resolution != "value"
        or len(owners) != len(offsets)
        or len(owners) != metadata.returned_records
    ):
        raise ValueError("Retained record counts or resolution disagree with metadata")
    cursor, previous = 0, -1
    for owner, offset, length in zip(owners, offsets, lengths, strict=True):
        if owner < previous or offset != cursor:
            raise ValueError("Retained records must be owner-sorted and packed")
        previous, cursor = owner, offset + length
    if cursor != len(words):
        raise ValueError("Retained record pool contains unreferenced words")
    columns = observations.columns
    for owner in set(owners):
        row = observations._position(owner)
        if (
            row == NULL_ID
            or columns["observation_status"][row] != 1
            or not columns["read_complete"][row]
        ):
            raise ValueError("Retained record owner lacks a complete observation")
        if (
            bisect_right(owners, owner) - bisect_left(owners, owner)
            != observations._state(row).count
        ):
            raise ValueError("Retained record count differs from its fingerprint")


def load_capture(snapshot: Snapshot) -> CapturedBundle:
    """Validate semantic roles after C5 byte-integrity verification; never contact C4.

    The declaration version is a content identity, distinct from the data version.
    Historical normalization descriptors are preserved without re-resolving aliases.
    """
    artifacts = TABLE_SCHEMAS["artifacts"].columns
    edges = TABLE_SCHEMAS["edges"].columns
    expected = {"c1_" + name for name in artifacts} | {
        "lineage_" + name for name in edges
    }
    expected |= {"c6_" + name for name in (*ROW_COLUMNS, "fingerprint_words")}
    expected |= {
        "record_" + name for name in ("artifact_id", "words", "offsets", "lengths")
    }
    expected |= {
        "names_payload",
        "names_offsets",
        "names_lengths",
        "discovery_complete",
        "capture_metadata",
        "declarations",
    }
    metadata, arrays = snapshot
    if set(arrays) != expected:
        raise ValueError("Unsupported local capture array inventory")
    control = _json_array(arrays["capture_metadata"], "metadata")
    enron = type(control) is dict and control.get("format") == ENRON_CAPTURE_FORMAT
    format_name = control.get("format") if type(control) is dict else None
    format_info = (
        _FORMAT_CAPTURES.get(format_name) if type(format_name) is str else None
    )
    format_capture = format_info is not None
    _fields(
        control,
        {
            "format",
            "version",
            "backend",
            "normalization_descriptor",
            "observation_resolution",
            "lineage_coverage",
        }
        | ({"lineage_failures", "source_manifest"} if enron else set())
        | ({"lineage_failures", format_info[1]} if format_info else set()),
        "capture metadata",
    )
    if (
        control["format"]
        != (
            ENRON_CAPTURE_FORMAT
            if enron
            else format_name if format_info else CAPTURE_FORMAT
        )
        or type(control["version"]) is not int
        or control["version"] != CAPTURE_VERSION
        or control["backend"] not in ("reference", "cpu", "cuda")
        or control["observation_resolution"] != "dataset"
        or control["lineage_coverage"]
        != ("UNKNOWN" if enron or format_capture else "COMPLETE_WITHIN_SCOPE")
    ):
        raise ValueError("Unsupported local capture format or policy")
    lineage_failures = ()
    if format_info:
        label, schema_key, schema_type, namespace_prefix = format_info
        if control["lineage_failures"] != [LINEAGE_FAILURE]:
            raise ValueError(
                label + " capture requires explicit unknown-lineage evidence"
            )
        lineage_failures = (LINEAGE_FAILURE,)
        schema = schema_type.from_descriptor(control[schema_key])
        require_sha256(metadata.source_version, label + " capture source version")
        if (
            not metadata.source_namespace.startswith(namespace_prefix)
            or not valid_source_id(
                metadata.source_namespace.removeprefix(namespace_prefix)
            )
            or metadata.source_consistency
            != (
                "verified-local-compute-sha256"
                if format_name in (DASK_CAPTURE_FORMAT, DASK_ARRAY_CAPTURE_FORMAT)
                else (
                    "verified-memory-sha256"
                    if format_name
                    in (
                        PANDAS_CAPTURE_FORMAT,
                        PANDAS_SERIES_CAPTURE_FORMAT,
                        NUMPY_CAPTURE_FORMAT,
                        NUMPY_STRUCTURED_CAPTURE_FORMAT,
                        POLARS_CAPTURE_FORMAT,
                    )
                    else "verified-local-sha256"
                )
            )
            or metadata.scope not in ("0", "1")
            or schema.identity != metadata.context.schema_id
            or (
                metadata.coverage != "COMPLETE"
                and metadata.expected_records is not None
            )
        ):
            raise ValueError(label + " capture source identities or counts disagree")
    if enron:
        if control["lineage_failures"] != [LINEAGE_FAILURE]:
            raise ValueError("Enron capture requires explicit unknown-lineage evidence")
        lineage_failures = (LINEAGE_FAILURE,)
        source_manifest = SourceManifest.from_bytes(
            canonical_json(control["source_manifest"])
        )
        if (
            metadata.source_namespace != ENRON_NAMESPACE
            or source_manifest.revision != metadata.source_version
            or source_manifest.expected_records != metadata.expected_records
            or metadata.source_consistency != "verified-immutable-git-revision"
            or metadata.scope not in ("0", "1")
        ):
            raise ValueError(
                "Enron capture source identities or expected counts disagree"
            )
    descriptor = control["normalization_descriptor"]
    if (
        type(descriptor) is not str
        or sha256(descriptor.encode("ascii")).hexdigest() != metadata.context.profile_id
    ):
        raise ValueError(
            "Captured normalization descriptor differs from profile identity"
        )
    if not format_capture and metadata.context.schema_id != (
        ENRON_RECORD_SCHEMA_ID if enron else LOCAL_RECORD_SCHEMA_ID
    ):
        raise ValueError("Unsupported local capture record schema")
    discovery = arrays["discovery_complete"]
    if (
        IntegerView(discovery).dtype != "uint8"
        or len(discovery) != 1
        or discovery[0] not in (0, 1)
    ):
        raise ValueError("Captured discovery completeness must be one boolean byte")
    catalog = ArtifactCatalog(
        metadata,
        {name: arrays["c1_" + name] for name in artifacts},
        (arrays["names_payload"], arrays["names_offsets"], arrays["names_lengths"]),
        discovery_complete=bool(discovery[0]),
    )
    if enron or format_capture:
        identifiers = [0, 1] if metadata.scope == "0" else [1]
        if (
            list(catalog.columns["artifact_id"]) != identifiers
            or list(catalog.columns["parent_id"])
            != [NULL_ID if item == 0 else 0 for item in identifiers]
            or list(catalog.columns["kind_id"])
            != [int(item == 1) for item in identifiers]
        ):
            raise ValueError(
                "Capture requires the declared logical source and records artifacts"
            )
    observations = ArtifactObservations(
        ComparisonContext.from_metadata(
            metadata, discovery_complete=bool(discovery[0])
        ),
        {name: arrays["c6_" + name] for name in (*ROW_COLUMNS, "fingerprint_words")},
    )
    for artifact_name, observation_name in (
        ("artifact_id", "artifact_id"),
        ("parent_id", "parent_id"),
        ("kind_id", "level"),
    ):
        if catalog.columns[artifact_name] != observations.columns[observation_name]:
            raise ValueError("Captured inventory and observation identities disagree")
    count = cursor = errors = 0
    for row, status in enumerate(observations.columns["observation_status"]):
        columns = observations.columns
        if columns["fingerprint_offset"][row] != cursor:
            raise ValueError("Captured fingerprint pool must be packed")
        cursor += columns["fingerprint_length"][row]
        if columns["level"][row]:
            if status not in (1, 2) or columns["read_complete"][row] != int(
                status == 1
            ):
                raise ValueError(
                    "Captured datasets require complete or failed read observations"
                )
            errors += int(status == 2)
        if status:
            timestamp = observations.columns["observed_at_ns"][row]
            if not metadata.started_at_ns <= timestamp <= metadata.finished_at_ns:
                raise ValueError("Observation timestamp lies outside capture interval")
        if status == 1:
            count += observations._state(row).count
    if count != metadata.returned_records:
        raise ValueError("Captured fingerprint counts disagree with returned records")
    if cursor != len(observations.columns["fingerprint_words"]):
        raise ValueError("Captured fingerprint pool contains unreferenced words")
    if errors != len(metadata.failures):
        raise ValueError("Captured failed reads disagree with failure metadata")
    _retention(snapshot, observations)
    declarations = _declarations(_json_array(arrays["declarations"], "declarations"))
    graph_columns = {name: arrays["lineage_" + name] for name in edges}
    if (enron or format_capture) and (
        declarations["evidence"]
        or declarations["transforms"]
        or any(len(values) for values in graph_columns.values())
    ):
        raise ValueError("Capture cannot invent unsupported upstream lineage")
    declaration_version = "sha256:" + content_identity(
        {
            "family": "captured-c4-declarations-v1",
            "namespace": metadata.source_namespace,
            "scope": metadata.scope,
            "coverage": control["lineage_coverage"],
            **({"failures": list(lineage_failures)} if enron or format_capture else {}),
            **declarations,
        },
        {"artifact_id": arrays["c1_artifact_id"], **graph_columns},
    )
    evidence = tuple(
        Evidence(
            _word(entry["evidence_id"]),
            EvidenceKind.DECLARED,
            metadata.source_namespace,
            declaration_version,
            True,
        )
        for entry in declarations["evidence"]
    )
    transforms = tuple(
        TransformRule(
            transform_id=_word(entry["transform_id"]),
            source_version=declaration_version,
            name=entry["name"],
            key_field_id=_word(entry["key_field_id"]),
            amount_field_id=_word(entry["amount_field_id"]),
            integer_factor=entry["integer_factor"],
            source_unit=entry["source_unit"],
            target_unit=entry["target_unit"],
        )
        for entry in declarations["transforms"]
    )
    graph = LineageGraph(
        LineageContext(
            metadata.source_namespace,
            declaration_version,
            metadata.scope,
            control["lineage_coverage"],
            failures=lineage_failures,
            snapshot_id=metadata.snapshot_id,
        ),
        arrays["c1_artifact_id"],
        graph_columns,
        evidence_ids=array("Q", (entry.evidence_id for entry in evidence)),
        transform_ids=array("Q", (entry.transform_id for entry in transforms)),
    )
    return CapturedBundle(
        snapshot,
        catalog,
        observations,
        LineageIndex(graph),
        evidence,
        transforms,
        control["backend"],
        descriptor,
    )
