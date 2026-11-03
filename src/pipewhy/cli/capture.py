"""Capture C4 observations and declarations in a self-contained, versioned C5 bundle."""

from array import array
from collections.abc import Generator, Iterable, Iterator
from contextlib import closing
from typing import NamedTuple
from hashlib import sha256
from time import monotonic_ns, time_ns
from uuid import uuid4

from pipewhy.adapters.enron import EnronAdapter, EnronConfiguration, prepare_source
from pipewhy.adapters.csv import CsvAdapter, CsvSource
from pipewhy.adapters.tsv import TsvAdapter, TsvSource
from pipewhy.adapters.jsonl import JsonlAdapter, JsonlSource
from pipewhy.adapters.json_document import JsonDocumentAdapter, JsonDocumentSource
from pipewhy.adapters.parquet import ParquetAdapter, ParquetSource
from pipewhy.adapters.orc import OrcAdapter, OrcSource
from pipewhy.adapters.dask import (
    DaskAdapter,
    DaskSource,
    DaskArrayAdapter,
    DaskArraySource,
)
from pipewhy.adapters.pandas import (
    PandasAdapter,
    PandasSource,
    PandasSeriesAdapter,
    PandasSeriesSource,
)
from pipewhy.adapters.polars import PolarsAdapter, PolarsSource
from pipewhy.adapters.numpy import (
    NumpyAdapter,
    NumpySource,
    NumpyStructuredAdapter,
    NumpyStructuredSource,
)
from pipewhy.adapters.xml import XmlAdapter, XmlSource
from pipewhy.adapters.avro import AvroAdapter, AvroSource
from pipewhy.formats import (
    CsvReadError,
    TsvReadError,
    JsonlReadError,
    JsonDocumentReadError,
    ParquetReadError,
    OrcReadError,
    PandasReadError,
    DaskReadError,
    PolarsReadError,
    NumpyReadError,
    XmlReadError,
    AvroReadError,
)
from pipewhy.adapters.enron.reader import (
    EnronReadError,
    RECORD_SCHEMA_ID as ENRON_RECORD_SCHEMA_ID,
)
from pipewhy.adapters.local import LocalFixtureAdapter
from pipewhy.adapters.local.records import captured_record_batches, encoded_records
from pipewhy.adapters.local.source import SOURCE_VERSIONS
from pipewhy.cli.config import SourceConfiguration
from pipewhy.compare.observations import BYTE_COLUMNS, ROW_COLUMNS
from pipewhy.fingerprint import cpu as cpu_backend, cuda as cuda_backend
from pipewhy.fingerprint.dispatch import select_host_backend
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.fingerprint.state import fingerprint
from pipewhy.model.tables import NULL_ID
from pipewhy.normalize.batches import RecordBatch, batch_views
from pipewhy.normalize.profiles import Profile
from pipewhy.snapshots import LocalSnapshotStore, SnapshotMetadata
from pipewhy.snapshots.manifest import snapshot_id as valid_snapshot_id
from pipewhy.snapshots.capture import (
    CAPTURE_FORMAT as CAPTURE_FORMAT,
    CAPTURE_VERSION as CAPTURE_VERSION,
    capture_arrays,
)
from pipewhy.snapshots.store import Snapshot

LOCAL_RECORD_SCHEMA_ID = sha256(
    b"C4: field 0=uint64 row_id; field 1=int cents or decimal dollars"
).hexdigest()


class _ReadPlan(NamedTuple):
    expected_records: int | None
    batches: Generator[RecordBatch]
    failure: str | None


def _plan_read(
    adapter: (
        LocalFixtureAdapter
        | EnronAdapter
        | CsvAdapter
        | TsvAdapter
        | JsonlAdapter
        | JsonDocumentAdapter
        | ParquetAdapter
        | NumpyStructuredAdapter
        | NumpyAdapter
        | PolarsAdapter
        | PandasSeriesAdapter
        | DaskArrayAdapter
        | DaskAdapter
        | PandasAdapter
        | OrcAdapter
        | XmlAdapter
        | AvroAdapter
    ),
    artifact: int,
    source_version: str,
    profile: Profile,
    batch_size: int,
) -> _ReadPlan:
    if isinstance(
        adapter,
        (
            CsvAdapter,
            TsvAdapter,
            JsonlAdapter,
            JsonDocumentAdapter,
            ParquetAdapter,
            OrcAdapter,
            PandasAdapter,
            DaskAdapter,
            DaskArrayAdapter,
            PandasSeriesAdapter,
            PolarsAdapter,
            NumpyAdapter,
            NumpyStructuredAdapter,
            XmlAdapter,
            AvroAdapter,
        ),
    ):
        return _ReadPlan(
            None,
            adapter.read(
                artifact, source_version, profile=profile, batch_size=batch_size
            ),
            None,
        )
    if isinstance(adapter, EnronAdapter):
        return _ReadPlan(
            adapter.source.manifest.expected_records,
            adapter.read(
                artifact, source_version, profile=profile, batch_size=batch_size
            ),
            None,
        )
    read = adapter.read(
        artifact, source_version, profile=profile, batch_size=batch_size
    )
    if read.expected_records is None:
        raise ValueError("Capture requires known expected record counts")
    return _ReadPlan(
        read.expected_records,
        captured_record_batches(read),
        None if read.status == "COMPLETE" else read.reason or "SOURCE_READ_UNAVAILABLE",
    )


def _retained_batches(
    batches: Iterable[RecordBatch], records: dict[str, array[int]], artifact: int
) -> Iterator[RecordBatch]:
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        base = len(records["words"])
        records["words"].extend(words)
        records["offsets"].extend(base + offset for offset in offsets)
        records["lengths"].extend(lengths)
        records["artifact_id"].extend([artifact] * len(offsets))
        yield batch


def scan_source(
    source: (
        SourceConfiguration
        | CsvSource
        | TsvSource
        | JsonlSource
        | JsonDocumentSource
        | ParquetSource
        | NumpyStructuredSource
        | NumpySource
        | PolarsSource
        | PandasSeriesSource
        | DaskArraySource
        | DaskSource
        | PandasSource
        | OrcSource
        | XmlSource
        | AvroSource
    ),
    store: LocalSnapshotStore,
    source_version: str,
    *,
    snapshot_id: str | None = None,
    scope: int = 0,
    profile: Profile | str = Profile.STRICT,
    mode: Mode | str = Mode.MULTISET,
    backend: str = "reference",
    batch_size: int = 1024,
    retain: str = "dataset",
    parent_id: str | None = None,
) -> Snapshot:
    """Publish only after capture succeeds; expected read failures remain explicit observations.

    Value retention preserves C2 records, while C6 observations remain at dataset
    resolution. Observation timestamps are capture times, never operation windows.
    Times use the initial wall clock plus monotonic elapsed time to withstand
    clock changes during a capture.
    """
    local_format = isinstance(
        source,
        (
            CsvSource,
            TsvSource,
            JsonlSource,
            JsonDocumentSource,
            ParquetSource,
            OrcSource,
            PandasSource,
            DaskSource,
            DaskArraySource,
            PandasSeriesSource,
            PolarsSource,
            NumpySource,
            NumpyStructuredSource,
            XmlSource,
            AvroSource,
        ),
    )
    if not local_format and source.kind not in ("local-fixture", "enron"):
        raise ValueError("Scan requires a local-fixture or enron source")
    if (
        not local_format
        and source.kind == "local-fixture"
        and source_version not in SOURCE_VERSIONS
    ):
        raise ValueError("Unknown fixture source version")
    enron_settings = (
        EnronConfiguration(
            source.path,
            source_version,
            source.offline,
            source.source_limit,
            source.metadata_limit,
        )
        if not local_format and source.kind == "enron"
        else None
    )
    backend = select_host_backend(backend)
    if retain not in ("dataset", "value"):
        raise ValueError("Scan retention must be dataset or value")
    identifier = valid_snapshot_id(
        snapshot_id if snapshot_id is not None else uuid4().hex
    )
    profile = Profile(profile)
    context = FingerprintContext(
        (
            source.schema.identity
            if local_format
            else (
                ENRON_RECORD_SCHEMA_ID
                if source.kind == "enron"
                else LOCAL_RECORD_SCHEMA_ID
            )
        ),
        profile.identity,
        mode,
    )
    started = time_ns()
    clock_started = monotonic_ns()

    def captured_at_ns() -> int:
        return started + monotonic_ns() - clock_started

    if backend == "cuda":
        cuda_backend.fingerprint_batches_from_host((), context)
    if isinstance(source, CsvSource):
        adapter = CsvAdapter(source)
    elif isinstance(source, TsvSource):
        adapter = TsvAdapter(source)
    elif isinstance(source, JsonlSource):
        adapter = JsonlAdapter(source)
    elif isinstance(source, JsonDocumentSource):
        adapter = JsonDocumentAdapter(source)
    elif isinstance(source, ParquetSource):
        adapter = ParquetAdapter(source)
    elif isinstance(source, NumpyStructuredSource):
        adapter = NumpyStructuredAdapter(source)
    elif isinstance(source, NumpySource):
        adapter = NumpyAdapter(source)
    elif isinstance(source, PolarsSource):
        adapter = PolarsAdapter(source)
    elif isinstance(source, PandasSeriesSource):
        adapter = PandasSeriesAdapter(source)
    elif isinstance(source, DaskArraySource):
        adapter = DaskArrayAdapter(source)
    elif isinstance(source, DaskSource):
        adapter = DaskAdapter(source)
    elif isinstance(source, PandasSource):
        adapter = PandasAdapter(source)
    elif isinstance(source, OrcSource):
        adapter = OrcAdapter(source)
    elif isinstance(source, XmlSource):
        adapter = XmlAdapter(source)
    elif isinstance(source, AvroSource):
        adapter = AvroAdapter(source)
    elif enron_settings is not None:
        adapter = EnronAdapter(prepare_source(enron_settings))
    else:
        adapter = LocalFixtureAdapter(source.path)
    discovery = adapter.discover(scope, batch_size=batch_size)
    lineage = adapter.lineage(scope)
    if parent_id is not None:
        parent = store.open(parent_id).metadata
        if (parent.source_namespace, parent.scope, parent.context) != (
            discovery.namespace,
            str(scope),
            context,
        ):
            raise ValueError(
                "Parent snapshot namespace, scope or fingerprint context differs"
            )
    artifacts = {
        name: array("B" if name == "kind_id" else "Q")
        for name in ("artifact_id", "parent_id", "kind_id", "name_id")
    }
    observations = {
        name: array("B" if name in BYTE_COLUMNS else "Q") for name in ROW_COLUMNS
    }
    observations["fingerprint_words"] = array("Q")
    records = {
        name: array("Q") for name in ("artifact_id", "words", "offsets", "lengths")
    }
    expected_records = returned_records = 0
    failures: list[str] = []
    for discovered in discovery.batches:
        for name, values in discovered.items():
            artifacts[name].extend(values)
        for row, artifact in enumerate(discovered["artifact_id"]):
            level = discovered["kind_id"][row]
            payload = array("Q")
            status = complete = 0
            observation, observed_at = NULL_ID, 0
            if level:
                plan = _plan_read(
                    adapter, artifact, source_version, profile, batch_size
                )
                if plan.expected_records is not None:
                    expected_records += plan.expected_records
                observation, observed_at = 100 + artifact, captured_at_ns()
                failure = plan.failure
                if failure is None:
                    checkpoints = {
                        name: len(values) for name, values in records.items()
                    }
                    batches = (
                        _retained_batches(plan.batches, records, artifact)
                        if retain == "value"
                        else plan.batches
                    )
                    with closing(plan.batches):
                        try:
                            if backend == "cpu":
                                state = cpu_backend.fingerprint_batches(
                                    batches, context
                                )
                            elif backend == "cuda":
                                state = cuda_backend.fingerprint_batches_from_host(
                                    batches, context
                                ).value
                            else:
                                state = fingerprint(encoded_records(batches), context)
                        except EnronReadError as error:
                            for name, checkpoint in checkpoints.items():
                                del records[name][checkpoint:]
                            failure = (
                                f"{error.reason};records_seen={error.records_seen}"
                            )
                        except (
                            CsvReadError,
                            TsvReadError,
                            JsonlReadError,
                            JsonDocumentReadError,
                            ParquetReadError,
                            OrcReadError,
                            PandasReadError,
                            DaskReadError,
                            PolarsReadError,
                            NumpyReadError,
                            XmlReadError,
                            AvroReadError,
                        ) as error:
                            for name, checkpoint in checkpoints.items():
                                del records[name][checkpoint:]
                            failure = error.reason
                        else:
                            if (
                                plan.expected_records is not None
                                and state.count != plan.expected_records
                            ):
                                raise ValueError(
                                    "Completed source read count differs from expected records"
                                )
                            payload = state.words
                            returned_records += state.count
                            if plan.expected_records is None:
                                expected_records += state.count
                            complete = 1
                status = 1 if complete else 2
                if failure is not None:
                    failures.append(f"{artifact}:{failure}")
            values = (
                artifact,
                discovered["parent_id"][row],
                level,
                observation,
                observed_at,
                status,
                complete,
                len(observations["fingerprint_words"]),
                len(payload),
            )
            for name, value in zip(ROW_COLUMNS, values, strict=True):
                observations[name].append(value)
            observations["fingerprint_words"].extend(payload)
    coverage = (
        "COMPLETE"
        if not failures
        else ("PARTIAL" if returned_records else "UNAVAILABLE")
    )
    metadata = SnapshotMetadata(
        identifier,
        discovery.namespace,
        source_version,
        adapter.capabilities().consistency,
        str(scope),
        started,
        captured_at_ns(),
        context,
        retain,
        coverage,
        None if local_format and failures else expected_records,
        returned_records,
        tuple(failures),
        parent_id,
    )
    arrays = capture_arrays(
        artifacts=artifacts,
        observations=observations,
        records=records,
        discovery=discovery,
        lineage=lineage,
        backend=backend,
        profile=profile,
        source_manifest=(
            adapter.source.manifest if isinstance(adapter, EnronAdapter) else None
        ),
        csv_schema=source.schema if isinstance(source, CsvSource) else None,
        tsv_schema=source.schema if isinstance(source, TsvSource) else None,
        jsonl_schema=source.schema if isinstance(source, JsonlSource) else None,
        json_document_schema=(
            source.schema if isinstance(source, JsonDocumentSource) else None
        ),
        parquet_schema=source.schema if isinstance(source, ParquetSource) else None,
        orc_schema=source.schema if isinstance(source, OrcSource) else None,
        pandas_schema=source.schema if isinstance(source, PandasSource) else None,
        dask_schema=source.schema if isinstance(source, DaskSource) else None,
        dask_array_schema=(
            source.schema if isinstance(source, DaskArraySource) else None
        ),
        pandas_series_schema=(
            source.schema if isinstance(source, PandasSeriesSource) else None
        ),
        polars_schema=source.schema if isinstance(source, PolarsSource) else None,
        numpy_schema=source.schema if isinstance(source, NumpySource) else None,
        numpy_structured_schema=(
            source.schema if isinstance(source, NumpyStructuredSource) else None
        ),
        xml_schema=source.schema if isinstance(source, XmlSource) else None,
        avro_schema=source.schema if isinstance(source, AvroSource) else None,
    )
    return store.publish(metadata, arrays)


scan_fixture = scan_source
