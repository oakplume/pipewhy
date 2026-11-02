"""Prepare source-bound shard plans; workers never resolve an upstream revision."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from pipewhy.adapters.enron import (
    EnronConfiguration,
    PinnedSource,
    SourceManifest,
    prepare_source,
)
from pipewhy.adapters.enron.cache import verified_file
from pipewhy.adapters.enron.reader import RECORD_SCHEMA_ID, _arrow, _validate_schema
from pipewhy.adapters.enron.source import NAMESPACE, _scope
from pipewhy.execution.plan import ExecutionPlan, Partition, validate_policy
from pipewhy.execution.store import persist_plan, persist_source
from pipewhy.fingerprint.records import FingerprintContext, Mode
from pipewhy.normalize.profiles import Profile


@dataclass(frozen=True)
class PreparedExecution:
    source: PinnedSource
    plan: ExecutionPlan
    directory: Path


def _validate_source(plan: ExecutionPlan, manifest: SourceManifest) -> Profile:
    if (
        plan.source_namespace != NAMESPACE
        or plan.source_version != manifest.revision
        or plan.context.schema_id != RECORD_SCHEMA_ID
        or plan.artifact_id != 1
        or plan.scope not in ("0", "1")
        or plan.expected_records != manifest.expected_records
        or tuple(part.selector for part in plan.partitions)
        != tuple(f"shard:{item}" for item in range(len(manifest.files)))
    ):
        raise ValueError("Worker plan differs from the selected Enron source contract")
    profiles = {profile.identity: profile for profile in Profile}
    if plan.context.profile_id not in profiles:
        raise ValueError("Worker normalization profile is unsupported by this runtime")
    return profiles[plan.context.profile_id]


def prepare_enron_execution(
    configuration: EnronConfiguration,
    root: str | Path,
    *,
    scope: int = 0,
    profile: Profile | str = Profile.STRICT,
    mode: Mode | str = Mode.MULTISET,
    backend: str = "reference",
    workers: int = 4,
    max_attempts: int = 2,
    timeout_ms: int = 600000,
    batch_size: int = 128,
) -> PreparedExecution:
    """Verify shard/schema/count metadata and persist the complete inventory.

    This prepares a plan, not a completed execution or a C5 observation. Cache
    preparation is explicit here; persisted source identities contain no host path.
    """
    validate_policy(backend, workers, max_attempts, timeout_ms, batch_size)
    _scope(scope)
    profile = Profile(profile)
    context = FingerprintContext(RECORD_SCHEMA_ID, profile.identity, mode)
    source = prepare_source(configuration)
    arrow, parquet = _arrow()
    cursor = 0
    partitions = []
    for index, (path, descriptor) in enumerate(
        zip(source.paths, source.manifest.files, strict=True)
    ):
        with verified_file(path, descriptor) as handle:
            reader = parquet.ParquetFile(handle)
            _validate_schema(reader.schema_arrow, arrow)
            count = reader.metadata.num_rows
        partitions.append(Partition(f"shard:{index}", cursor, count))
        cursor += count
    payload = source.manifest.to_bytes()
    plan = ExecutionPlan(
        NAMESPACE,
        source.manifest.revision,
        sha256(payload).hexdigest(),
        str(scope),
        1,
        context,
        source.manifest.expected_records,
        tuple(partitions),
        backend,
        workers,
        max_attempts,
        timeout_ms,
        batch_size,
    )
    directory = persist_plan(root, plan)
    persist_source(directory, payload)
    return PreparedExecution(source, plan, directory)
