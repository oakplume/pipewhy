"""Pinned public Enron dataset preparation; network access is always explicit."""

from pipewhy.adapters.enron.cache import (
    EnronConfiguration,
    PinnedSource,
    SourceFile,
    SourceManifest,
    prepare_source,
)
from pipewhy.adapters.enron.reader import (
    EnronReadError,
    iter_record_batches,
    iter_shard_batches,
)
from pipewhy.adapters.enron.source import EnronAdapter

__all__ = [
    "EnronConfiguration",
    "PinnedSource",
    "SourceFile",
    "SourceManifest",
    "prepare_source",
    "EnronReadError",
    "iter_record_batches",
    "EnronAdapter",
    "iter_shard_batches",
]
