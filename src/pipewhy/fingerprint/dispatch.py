"""Backend policy for normalized host-resident C2 batches."""

from importlib.util import find_spec


def select_host_backend(requested: str) -> str:
    """Keep auto work on the host; installed CPU failures must remain visible."""
    if requested not in ("reference", "cpu", "cuda", "auto"):
        raise ValueError("Scan backend must be reference, cpu, cuda or auto")
    if requested == "auto":
        return "reference" if find_spec("numba") is None else "cpu"
    return requested
