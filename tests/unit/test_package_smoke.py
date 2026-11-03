from importlib import metadata
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from tools import package_smoke

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src" / "pipewhy"


def test_installed_enron_binary_and_mapping():
    package_smoke.check_enron()


def test_enron_reader_version_mismatch_is_not_hidden(monkeypatch):
    import pyarrow

    monkeypatch.setattr(pyarrow, "__version__", "999")
    with pytest.raises(ValueError, match="qualified version"):
        package_smoke.check_enron()


def test_enron_empty_conversion_is_not_success(monkeypatch):
    monkeypatch.setattr(
        "pipewhy.adapters.enron.reader.iter_record_batches", lambda source: iter(())
    )
    with pytest.raises(ValueError, match="C2 reference"):
        package_smoke.check_enron()


def test_actual_package_modules_and_entry_point():
    package_smoke.check_installation(metadata.version("pipewhy"), ROOT, SOURCE)


def test_wrong_version_is_rejected():
    with pytest.raises(ValueError, match="version differs"):
        package_smoke.check_installation("9999", ROOT, SOURCE)


def test_missing_module_is_detected_from_source_inventory(tmp_path):
    (tmp_path / "__init__.py").write_text("")
    (tmp_path / "omitted_from_wheel.py").write_text("answer = 42\n")
    with pytest.raises(ValueError, match="module inventory"):
        package_smoke.check_installation(metadata.version("pipewhy"), ROOT, tmp_path)


def test_source_tree_leak_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="isolated installation"):
        package_smoke.check_installation(metadata.version("pipewhy"), tmp_path, SOURCE)


def test_silent_missing_module_is_not_ignored(monkeypatch):
    def fail_import(name):
        raise ModuleNotFoundError("missing runtime dependency")

    monkeypatch.setattr(package_smoke, "import_module", fail_import)
    with pytest.raises(ModuleNotFoundError, match="runtime dependency"):
        package_smoke.check_installation(metadata.version("pipewhy"), ROOT, SOURCE)


def test_missing_module_origin_is_rejected(monkeypatch):
    package = ModuleType("pipewhy")
    package.__path__ = []
    package.__file__ = None
    monkeypatch.setattr(package_smoke, "import_module", lambda name: package)
    monkeypatch.setattr(package_smoke.pkgutil, "walk_packages", lambda *args: [])
    source = ROOT / "src" / "pipewhy"
    monkeypatch.setattr(
        package_smoke.Path, "rglob", lambda *args: [source / "__init__.py"]
    )
    with pytest.raises(ValueError, match="isolated installation"):
        package_smoke.check_installation(metadata.version("pipewhy"), ROOT, SOURCE)


@pytest.mark.parametrize(
    "entries",
    [
        [],
        [SimpleNamespace(group="other", name="pipewhy")],
        [SimpleNamespace(group="console_scripts", name="other")],
        [SimpleNamespace(group="console_scripts", name="pipewhy", load=lambda: None)],
        [SimpleNamespace(group="console_scripts", name="pipewhy")] * 2,
    ],
)
def test_missing_duplicate_or_noncallable_entry_point(monkeypatch, entries):
    installed_version = metadata.version("pipewhy")
    monkeypatch.setattr(
        package_smoke.metadata,
        "distribution",
        lambda name: SimpleNamespace(entry_points=entries, version=installed_version),
    )
    with pytest.raises(ValueError, match="entry point"):
        package_smoke.check_installation(metadata.version("pipewhy"), ROOT, SOURCE)


@pytest.mark.parametrize("options", [[], ["--cpu"], ["--cuda"], ["--cpu", "--cuda"]])
def test_smoke_command_parses_and_validates(monkeypatch, options):
    monkeypatch.setattr(
        "sys.argv",
        [
            "package_smoke.py",
            metadata.version("pipewhy"),
            str(ROOT),
            str(SOURCE),
            *options,
        ],
    )
    assert package_smoke.main() == 0


@pytest.mark.parametrize("name", ["cuMemGetAddressRange", "cuStreamSynchronize"])
def test_cuda_binary_api_break_is_not_hidden(monkeypatch, name):
    from importlib import import_module

    driver = import_module("cuda.bindings.driver")
    monkeypatch.setattr(driver, name, None)
    with pytest.raises(ValueError, match="missing callable " + name):
        package_smoke.check_cuda_bindings()


def test_cuda_binary_import_failure_is_not_ignored(monkeypatch):
    def broken(name):
        assert name == "cuda.bindings.driver"
        raise ImportError("CUDA binding binary ABI mismatch")

    monkeypatch.setattr(package_smoke, "import_module", broken)
    with pytest.raises(ImportError, match="ABI mismatch"):
        package_smoke.check_cuda_bindings()


@pytest.mark.parametrize(
    "package,version", [("numpy", "2.5.4"), ("numba_cuda", "0.31.0")]
)
def test_cuda_compiler_version_break_is_rejected(monkeypatch, package, version):
    from importlib import import_module

    monkeypatch.setattr(import_module(package), "__version__", version)
    with pytest.raises(ValueError, match="compiler profile differs"):
        package_smoke.check_cuda_compiler()


def test_cuda_compiler_missing_api_is_rejected(monkeypatch):
    from importlib import import_module

    monkeypatch.setattr(import_module("numba.cuda"), "jit", None)
    with pytest.raises(ValueError, match="missing callable jit"):
        package_smoke.check_cuda_compiler()


def test_native_cpu_smoke_rejects_silent_wrong_digest(monkeypatch):
    from array import array

    monkeypatch.setattr(
        "pipewhy.fingerprint.cpu.record_contributions",
        lambda *args, **kwargs: array("Q", [0, 0, 0, 0]),
    )
    with pytest.raises(ValueError, match="CPU digest differs"):
        package_smoke.check_cpu()


@pytest.mark.parametrize(
    "operation,message",
    [
        ("fingerprint_batch", "aggregate differs"),
        ("fingerprint_batches", "stream differs"),
    ],
)
def test_native_cpu_smoke_rejects_broken_aggregation_or_streaming(
    monkeypatch, operation, message
):
    from pipewhy.fingerprint.state import FingerprintState

    def broken(*args, **kwargs):
        context = args[3] if operation == "fingerprint_batch" else args[1]
        return FingerprintState.empty(context, start=kwargs["start"])

    monkeypatch.setattr(f"pipewhy.fingerprint.cpu.{operation}", broken)
    with pytest.raises(ValueError, match=message):
        package_smoke.check_cpu()


@pytest.mark.parametrize(
    "kind", ["avro", "parquet", "orc", "pandas", "numpy", "polars"]
)
def test_format_package_smoke_checks_real_records(kind):
    getattr(package_smoke, "check_" + kind)()


@pytest.mark.parametrize(
    "kind", ["avro", "parquet", "orc", "pandas", "numpy", "polars"]
)
def test_format_package_smoke_rejects_empty_results(monkeypatch, kind):
    import pipewhy.formats as formats

    monkeypatch.setattr(
        formats, "read_" + kind + "_batches", lambda *args, **kwargs: ()
    )
    with pytest.raises(ValueError, match="C2 reference"):
        getattr(package_smoke, "check_" + kind)()


def test_format_flags_dispatch_to_requested_checks(monkeypatch):
    calls = []
    monkeypatch.setattr(package_smoke, "check_installation", lambda *args: None)
    monkeypatch.setattr(package_smoke, "check_avro", lambda: calls.append("avro"))
    monkeypatch.setattr(package_smoke, "check_parquet", lambda: calls.append("parquet"))
    monkeypatch.setattr(package_smoke, "check_orc", lambda: calls.append("orc"))
    monkeypatch.setattr(package_smoke, "check_pandas", lambda: calls.append("pandas"))
    monkeypatch.setattr(package_smoke, "check_numpy", lambda: calls.append("numpy"))
    monkeypatch.setattr(package_smoke, "check_polars", lambda: calls.append("polars"))
    monkeypatch.setattr(
        "sys.argv",
        [
            "package_smoke.py",
            "0.1",
            str(ROOT),
            str(SOURCE),
            "--avro",
            "--parquet",
            "--orc",
            "--pandas",
            "--numpy",
            "--polars",
        ],
    )
    assert package_smoke.main() == 0 and calls == [
        "avro",
        "parquet",
        "orc",
        "pandas",
        "numpy",
        "polars",
    ]


def test_dask_package_smoke_and_dispatch(monkeypatch):
    package_smoke.check_dask()
    calls = []
    monkeypatch.setattr(package_smoke, "check_installation", lambda *args: None)
    monkeypatch.setattr(package_smoke, "check_dask", lambda: calls.append("dask"))
    monkeypatch.setattr(
        "sys.argv", ["package_smoke.py", "0.1", str(ROOT), str(SOURCE), "--dask"]
    )
    assert package_smoke.main() == 0 and calls == ["dask"]


def test_enron_flag_dispatches_to_its_check(monkeypatch):
    calls = []
    monkeypatch.setattr(package_smoke, "check_installation", lambda *args: None)
    monkeypatch.setattr(package_smoke, "check_enron", lambda: calls.append("enron"))
    monkeypatch.setattr(
        "sys.argv", ["package_smoke.py", "0.1", str(ROOT), str(SOURCE), "--enron"]
    )
    assert package_smoke.main() == 0 and calls == ["enron"]
