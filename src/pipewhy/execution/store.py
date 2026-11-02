"""Publish and reopen bounded execution plans without overwriting run identity."""

import os
from pathlib import Path
import stat
import tempfile
from hashlib import sha256

from pipewhy.execution.plan import ExecutionPlan, MAX_PLAN_BYTES


def load_plan(directory: str | Path) -> ExecutionPlan:
    directory = Path(directory)
    path = directory / "plan.json"
    if directory.is_symlink() or not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("Execution plans require owned directories and regular files")
    with path.open("rb") as source:
        payload = source.read(MAX_PLAN_BYTES + 1)
    plan = ExecutionPlan.from_bytes(payload)
    if directory.name != plan.identity:
        raise ValueError("Execution plan content differs from its directory identity")
    return plan


def _publish_document(directory: Path, filename: str, payload: bytes) -> bool:
    descriptor, name = tempfile.mkstemp(
        prefix=".execution-", suffix=".partial", dir=directory
    )
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(payload)
            output.flush()
            os.fsync(output.fileno())
        try:
            os.link(temporary, directory / filename)
        except FileExistsError:
            target = directory / filename
            if not stat.S_ISREG(target.lstat().st_mode):
                raise ValueError("Execution documents must be regular files")
            with target.open("rb") as source:
                existing = source.read(len(payload) + 1)
            if existing != payload:
                raise ValueError("Conflicting execution document already exists")
            return False
        return True
    finally:
        temporary.unlink()


def persist_plan(root: str | Path, plan: ExecutionPlan) -> Path:
    """Atomically admit one immutable plan; an identical retry is idempotent."""
    directory = Path(root) / plan.identity
    if directory.is_symlink():
        raise ValueError("Execution plan directory must not be a symlink")
    directory.mkdir(parents=True, exist_ok=True)
    _publish_document(directory, "plan.json", plan.to_bytes())
    load_plan(directory)
    return directory


def persist_source(directory: str | Path, payload: bytes) -> None:
    directory = Path(directory)
    plan = load_plan(directory)
    if (
        len(payload) > MAX_PLAN_BYTES
        or sha256(payload).hexdigest() != plan.source_identity
    ):
        raise ValueError(
            "Execution source document differs from its planned identity or limit"
        )
    _publish_document(directory, "source.json", payload)


def load_source(directory: str | Path) -> bytes:
    directory = Path(directory)
    plan = load_plan(directory)
    target = directory / "source.json"
    if not stat.S_ISREG(target.lstat().st_mode):
        raise ValueError("Execution source document must be a regular file")
    with target.open("rb") as source:
        payload = source.read(MAX_PLAN_BYTES + 1)
    if (
        len(payload) > MAX_PLAN_BYTES
        or sha256(payload).hexdigest() != plan.source_identity
    ):
        raise ValueError("Execution source document integrity mismatch")
    return payload
