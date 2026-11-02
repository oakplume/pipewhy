import pytest

from pipewhy.fingerprint import dispatch


@pytest.mark.parametrize("backend", ["reference", "cpu", "cuda"])
def test_explicit_backend_selection_does_not_probe_optional_packages(
    monkeypatch, backend
):
    def forbidden(name):
        raise AssertionError("Explicit selection probed optional packages")

    monkeypatch.setattr(dispatch, "find_spec", forbidden)
    assert dispatch.select_host_backend(backend) == backend


@pytest.mark.parametrize("installed,expected", [(False, "reference"), (True, "cpu")])
def test_host_auto_checks_cpu_provider_and_never_selects_or_probes_cuda(
    monkeypatch, installed, expected
):
    calls = []

    def spec(name):
        calls.append(name)
        assert name == "numba"
        return object() if installed else None

    monkeypatch.setattr(dispatch, "find_spec", spec)
    assert dispatch.select_host_backend("auto") == expected
    assert calls == ["numba"]


def test_invalid_backend_and_broken_provider_discovery_are_not_hidden(monkeypatch):
    with pytest.raises(ValueError, match="backend"):
        dispatch.select_host_backend("tpu")

    def broken(name):
        raise ValueError("broken provider module specification")

    monkeypatch.setattr(dispatch, "find_spec", broken)
    with pytest.raises(ValueError, match="provider module specification"):
        dispatch.select_host_backend("auto")
