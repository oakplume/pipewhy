"""Check the installed distribution from outside its source checkout."""

import argparse
from importlib import import_module, metadata
from pathlib import Path
import pkgutil
from tempfile import TemporaryDirectory


def check_installation(expected_version: str, environment: Path, source: Path) -> None:
    if metadata.version("pipewhy") != expected_version:
        raise ValueError("Installed distribution version differs from the build")
    package = import_module("pipewhy")
    modules = ["pipewhy"] + [
        item.name for item in pkgutil.walk_packages(package.__path__, "pipewhy.")
    ]
    expected = set()
    for file in source.rglob("*.py"):
        parts = file.relative_to(source).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        expected.add(".".join(("pipewhy", *parts)))
    if set(modules) != expected:
        raise ValueError("Installed module inventory differs from package source")
    for name in modules:
        module = import_module(name)
        if module.__file__ is None or not Path(
            module.__file__
        ).resolve().is_relative_to(environment.resolve()):
            raise ValueError(f"{name} was not loaded from the isolated installation")
    scripts = [
        entry
        for entry in metadata.distribution("pipewhy").entry_points
        if entry.group == "console_scripts" and entry.name == "pipewhy"
    ]
    if len(scripts) != 1 or not callable(scripts[0].load()):
        raise ValueError("Distribution must provide one callable pipewhy entry point")


def check_cpu() -> None:
    from array import array
    from hashlib import sha256

    from pipewhy.fingerprint.cpu import (
        RecordBatch,
        fingerprint_batch,
        fingerprint_batches,
        record_contributions,
    )
    from pipewhy.fingerprint.records import (
        FingerprintContext,
        Mode,
        record_contribution,
    )
    from pipewhy.normalize.records import encode_record
    from pipewhy.fingerprint.state import fingerprint

    context = FingerprintContext(
        sha256(b"installed cpu smoke: binary field").hexdigest(), mode=Mode.ORDERED
    )
    record = encode_record([(0, bytes(range(256)))])
    position = 2**64 - 2
    limbs = record_contributions(
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
        context,
        start=position,
    )
    actual = sum(int(limb) << (64 * index) for index, limb in enumerate(limbs))
    if actual != record_contribution(record, context, position=position):
        raise ValueError("Installed native CPU digest differs from reference")
    expected = fingerprint([record, record], context, start=position - 1)
    if (
        fingerprint_batch(
            record.words * 2,
            array("Q", [0, len(record.words)]),
            array("Q", [len(record.words)] * 2),
            context,
            start=position - 1,
            partitions=2,
        )
        != expected
    ):
        raise ValueError("Installed native CPU aggregate differs from reference")
    batch = RecordBatch(
        context.profile_id,
        record.words,
        array("Q", [0]),
        array("Q", [len(record.words)]),
    )
    if (
        fingerprint_batches(iter((batch, batch)), context, start=position - 1)
        != expected
    ):
        raise ValueError("Installed native CPU stream differs from reference")


def check_cuda_bindings() -> None:
    """Load the binary driver binding without requiring or initializing a GPU."""
    driver = import_module("cuda.bindings.driver")
    for name in (
        "cuInit",
        "cuDeviceGetCount",
        "cuDriverGetVersion",
        "cuCtxGetDevice",
        "cuCtxGetCurrent",
        "cuPointerGetAttribute",
        "cuMemGetAddressRange",
        "cuStreamSynchronize",
        "CUstream",
    ):
        if not callable(getattr(driver, name, None)):
            raise ValueError(f"Installed CUDA binding is missing callable {name}")


def check_cuda_compiler() -> None:
    """Import the qualified compiler profile without requesting a device/context."""
    numpy = import_module("numpy")
    compiler = import_module("numba_cuda")
    if numpy.__version__ != "2.4.6" or compiler.__version__ != "0.30.4":
        raise ValueError(
            "Installed CUDA compiler profile differs from the qualified versions"
        )
    cuda = import_module("numba.cuda")
    for name in ("jit", "to_device", "device_array", "synchronize"):
        if not callable(getattr(cuda, name, None)):
            raise ValueError(f"Installed CUDA compiler is missing callable {name}")


def check_enron() -> None:
    """Exercise installed Parquet binaries and the exact C2 mapping without network."""
    from hashlib import sha256

    from pipewhy.adapters.enron import PinnedSource, SourceFile, SourceManifest
    from pipewhy.adapters.enron.reader import FIELD_NAMES, iter_record_batches
    from pipewhy.normalize.records import encode_record

    arrow = import_module("pyarrow")
    parquet = import_module("pyarrow.parquet")
    if arrow.__version__ != "26.0.0":
        raise ValueError("Installed Enron reader differs from the qualified version")
    schema = arrow.schema(
        [
            arrow.field(
                name,
                (
                    arrow.list_(arrow.field("element", arrow.string()))
                    if name in ("to", "cc", "bcc")
                    else (
                        arrow.timestamp("us", tz="UTC")
                        if name == "date"
                        else arrow.string()
                    )
                ),
            )
            for name in FIELD_NAMES
        ]
    )
    row = dict.fromkeys(FIELD_NAMES)
    row.update(
        to=["recipient@example.invalid", None], cc=[], body="Synthetic package probe"
    )
    with TemporaryDirectory(prefix="pipewhy-enron-") as directory:
        root = Path(directory)
        path = root / "train-00000-of-00001.parquet"
        parquet.write_table(arrow.Table.from_pylist([row], schema=schema), path)
        payload = path.read_bytes()
        descriptor = SourceFile(
            "data/" + path.name, len(payload), sha256(payload).hexdigest()
        )
        source = PinnedSource(root, SourceManifest("a" * 40, 1, (descriptor,)))
        batches = list(iter_record_batches(source))
    expected = encode_record(
        enumerate(
            (
                None,
                None,
                None,
                '["recipient@example.invalid",null]',
                "[]",
                None,
                None,
                "Synthetic package probe",
                None,
            )
        )
    )
    if (
        len(batches) != 1
        or batches[0].profile_id != expected.profile_id
        or memoryview(batches[0].words).tolist() != expected.words.tolist()
        or memoryview(batches[0].offsets).tolist() != [0]
        or memoryview(batches[0].lengths).tolist() != [len(expected.words)]
    ):
        raise ValueError("Installed Enron reader differs from the C2 reference")


def _check_format_records(batches) -> None:
    from pipewhy.normalize.batches import batch_views
    from pipewhy.normalize.records import encode_record

    actual = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        actual.extend(
            tuple(words[offset : offset + length])
            for offset, length in zip(offsets, lengths, strict=True)
        )
    expected = [
        tuple(encode_record([(1, value), (2, label)]).words)
        for value, label in ((-1, "café"), (2, None))
    ]
    if actual != expected:
        raise ValueError("Installed format reader differs from the C2 reference")


def check_avro() -> None:
    from hashlib import sha256
    import json

    from avro.datafile import DataFileWriter
    from avro.io import DatumWriter
    from avro.schema import parse
    from pipewhy.formats import (
        AvroField,
        AvroLimits,
        AvroSchema,
        AvroWorkerLimits,
        read_avro_batches,
    )

    writer_schema = {
        "type": "record",
        "name": "Orders",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "label", "type": ["null", "string"]},
        ],
    }
    schema = AvroSchema(
        json.dumps(writer_schema),
        (AvroField(1, "id", "long"), AvroField(2, "label", "string", True)),
        ("null",),
    )
    limits = AvroLimits(
        100000, 10000, 10, 10000, 10, 10, 10000, 10000, 100, 100, 1000, 10, 1000
    )
    worker = AvroWorkerLimits(1073741824, 15000, 4000, 10000)
    with TemporaryDirectory(prefix="pipewhy-avro-smoke-") as directory:
        path = Path(directory) / "records.avro"
        with path.open("wb") as stream:
            with DataFileWriter(
                stream, DatumWriter(), parse(json.dumps(writer_schema)), codec="null"
            ) as writer:
                writer.append({"id": -1, "label": "café"})
                writer.append({"id": 2, "label": None})
        version = sha256(path.read_bytes()).hexdigest()
        _check_format_records(
            read_avro_batches(
                path,
                sha256_hex=version,
                schema=schema,
                limits=limits,
                worker_limits=worker,
            )
        )


def check_parquet() -> None:
    from hashlib import sha256

    import pyarrow as pa
    import pyarrow.parquet as pq
    from pipewhy.formats import (
        ParquetField,
        ParquetLimits,
        ParquetSchema,
        ParquetWorkerLimits,
        read_parquet_batches,
    )

    schema = ParquetSchema(
        (ParquetField(1, "id", "int64"), ParquetField(2, "label", "text", True))
    )
    limits = ParquetLimits(100000, 90000, 10000, 10000, 1000, 10, 10, 10, 1000, 100)
    worker = ParquetWorkerLimits(1073741824, 15000, 4000, 10000)
    table = pa.Table.from_pylist(
        [{"id": -1, "label": "café"}, {"id": 2, "label": None}],
        schema=pa.schema(
            [pa.field("id", pa.int64(), nullable=False), pa.field("label", pa.string())]
        ),
    )
    with TemporaryDirectory(prefix="pipewhy-parquet-smoke-") as directory:
        path = Path(directory) / "records.parquet"
        pq.write_table(table, path, compression="zstd")
        version = sha256(path.read_bytes()).hexdigest()
        _check_format_records(
            read_parquet_batches(
                path,
                sha256_hex=version,
                schema=schema,
                limits=limits,
                worker_limits=worker,
            )
        )


def check_orc() -> None:
    from hashlib import sha256

    import pyarrow as pa
    import pyarrow.orc as pq
    from pipewhy.formats import (
        OrcField,
        OrcLimits,
        OrcSchema,
        OrcWorkerLimits,
        read_orc_batches,
    )

    schema = OrcSchema((OrcField(1, "id", "int64"), OrcField(2, "label", "text", True)))
    limits = OrcLimits(
        100000, 90000, 90000, 262144, 100, 10, 1000, 10, 255, 10, 1000, 100
    )
    worker = OrcWorkerLimits(1073741824, 15000, 4000, 10000)
    table = pa.Table.from_pylist(
        [{"id": -1, "label": "café"}, {"id": 2, "label": None}],
        schema=pa.schema(
            [pa.field("id", pa.int64(), nullable=False), pa.field("label", pa.string())]
        ),
    )
    with TemporaryDirectory(prefix="pipewhy-orc-smoke-") as directory:
        path = Path(directory) / "records.orc"
        pq.write_table(table, path, compression="uncompressed")
        version = sha256(path.read_bytes()).hexdigest()
        _check_format_records(
            read_orc_batches(
                path,
                sha256_hex=version,
                schema=schema,
                limits=limits,
                worker_limits=worker,
            )
        )


def check_pandas() -> None:
    import pandas as pd
    from pipewhy.formats import (
        PandasField,
        PandasLimits,
        PandasSchema,
        pandas_source_version,
        read_pandas_batches,
    )

    frame = pd.DataFrame(
        {
            "id": pd.array([-1, 2], dtype="Int64"),
            "label": pd.array(
                ["café", pd.NA], dtype=pd.StringDtype(storage="python", na_value=pd.NA)
            ),
        }
    )
    schema = PandasSchema(
        (PandasField(1, "id", "Int64"), PandasField(2, "label", "string-python", True))
    )
    limits = PandasLimits(10, 4, 1000, 10000, 10, 1000)
    version = pandas_source_version(frame, schema=schema, limits=limits)
    _check_format_records(
        read_pandas_batches(frame, sha256_hex=version, schema=schema, limits=limits)
    )


def check_numpy() -> None:
    import numpy as np
    from pipewhy.formats import (
        NumpyLimits,
        NumpySchema,
        numpy_source_version,
        read_numpy_batches,
    )

    source = np.array([[-1, 1], [2, 2]], dtype=">i8")
    schema = NumpySchema((1, 2), "big", 2)
    limits = NumpyLimits(10, 4, 10000, 10, 1000)
    version = numpy_source_version(source, schema=schema, limits=limits)
    from pipewhy.normalize.batches import batch_views
    from pipewhy.normalize.records import encode_record

    batches = read_numpy_batches(
        source, sha256_hex=version, schema=schema, limits=limits
    )
    rows = []
    for batch in batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        rows.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    expected = [
        tuple(encode_record([(1, -1), (2, 1)]).words),
        tuple(encode_record([(1, 2), (2, 2)]).words),
    ]
    if rows != expected:
        raise ValueError("NumPy package smoke C2 reference records disagree")


def check_polars() -> None:
    import polars as pl
    from pipewhy.formats import (
        PolarsField,
        PolarsLimits,
        PolarsSchema,
        polars_source_version,
        read_polars_batches,
    )

    frame = pl.DataFrame(
        {
            "id": pl.Series([-1, 2], dtype=pl.Int64),
            "label": pl.Series(["café", None], dtype=pl.String),
        }
    )
    schema = PolarsSchema(
        (PolarsField(1, "id", "int64"), PolarsField(2, "label", "string", True))
    )
    limits = PolarsLimits(10, 4, 1000, 10000, 10, 1000)
    version = polars_source_version(frame, schema=schema, limits=limits)
    _check_format_records(
        read_polars_batches(frame, sha256_hex=version, schema=schema, limits=limits)
    )


def check_dask() -> None:
    import dask
    import dask.dataframe as dd
    import dask.array as da
    import numpy as np
    import pandas as pd
    from pipewhy.formats import (
        DaskArrayLimits,
        DaskArraySchema,
        DaskLimits,
        DaskSchema,
        DaskWorkerLimits,
        NumpyLimits,
        NumpySchema,
        PandasField,
        PandasLimits,
        PandasSchema,
        dask_source_version,
        dask_array_source_version,
        read_dask_array_batches,
        read_dask_batches,
    )

    data = pd.DataFrame(
        {
            "id": pd.array([-1, 2], dtype="Int64"),
            "label": pd.array(
                ["café", pd.NA], dtype=pd.StringDtype(storage="python", na_value=pd.NA)
            ),
        }
    )
    with dask.config.set({"dataframe.convert-string": False}):
        frame = dd.from_pandas(data, npartitions=1, sort=False)
    schema = DaskSchema(
        PandasSchema(
            (
                PandasField(1, "id", "Int64"),
                PandasField(2, "label", "string-python", True),
            )
        )
    )
    limits = DaskLimits(PandasLimits(10, 4, 1000, 10000, 10, 1000), 1000000, 2)
    workers = DaskWorkerLimits(2147483648, 90000, 4000, 10000)
    version = dask_source_version(
        frame, schema=schema, limits=limits, worker_limits=workers
    )
    _check_format_records(
        read_dask_batches(
            frame,
            sha256_hex=version,
            schema=schema,
            limits=limits,
            worker_limits=workers,
        )
    )

    from pipewhy.normalize.batches import batch_views
    from pipewhy.normalize.records import encode_record

    array = da.from_array(np.array([-1, 2], dtype="<i8"), chunks=2)
    array_schema = DaskArraySchema(NumpySchema((0,), "little", 1))
    array_limits = DaskArrayLimits(NumpyLimits(10, 2, 10000, 10, 1000), 1000000, 2)
    array_version = dask_array_source_version(
        array, schema=array_schema, limits=array_limits, worker_limits=workers
    )
    array_batches = read_dask_array_batches(
        array,
        sha256_hex=array_version,
        schema=array_schema,
        limits=array_limits,
        worker_limits=workers,
    )
    actual = []
    for batch in array_batches:
        words, offsets, lengths = batch_views(batch.words, batch.offsets, batch.lengths)
        actual.extend(
            tuple(words[o : o + n]) for o, n in zip(offsets, lengths, strict=True)
        )
    expected = [tuple(encode_record([(0, value)]).words) for value in (-1, 2)]
    if actual != expected:
        raise ValueError("Dask Array package smoke C2 reference records disagree")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("environment", type=Path)
    parser.add_argument("source", type=Path)
    parser.add_argument("--cpu", action="store_true")
    parser.add_argument("--cuda", action="store_true")
    parser.add_argument("--enron", action="store_true")
    parser.add_argument("--avro", action="store_true")
    parser.add_argument("--parquet", action="store_true")
    parser.add_argument("--orc", action="store_true")
    parser.add_argument("--pandas", action="store_true")
    parser.add_argument("--numpy", action="store_true")
    parser.add_argument("--polars", action="store_true")
    parser.add_argument("--dask", action="store_true")
    arguments = parser.parse_args()
    check_installation(arguments.version, arguments.environment, arguments.source)
    if arguments.cpu:
        check_cpu()
    if arguments.cuda:
        check_cuda_bindings()
        check_cuda_compiler()
    if arguments.enron:
        check_enron()
    if arguments.avro:
        check_avro()
    if arguments.parquet:
        check_parquet()
    if arguments.orc:
        check_orc()
    if arguments.pandas:
        check_pandas()
    if arguments.numpy:
        check_numpy()
    if arguments.polars:
        check_polars()
    if arguments.dask:
        check_dask()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
