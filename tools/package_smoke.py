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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("environment", type=Path)
    parser.add_argument("source", type=Path)
    parser.add_argument("--cpu", action="store_true")
    parser.add_argument("--cuda", action="store_true")
    parser.add_argument("--enron", action="store_true")
    arguments = parser.parse_args()
    check_installation(arguments.version, arguments.environment, arguments.source)
    if arguments.cpu:
        check_cpu()
    if arguments.cuda:
        check_cuda_bindings()
        check_cuda_compiler()
    if arguments.enron:
        check_enron()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
