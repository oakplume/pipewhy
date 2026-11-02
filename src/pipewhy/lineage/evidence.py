"""Selected evidence metadata; bulk graph storage remains flat C1 arrays."""

from dataclasses import dataclass
from enum import IntEnum

from pipewhy.model.identities import require_id
from pipewhy.model.tables import NULL_ID


class EvidenceKind(IntEnum):
    DECLARED = 0
    OBSERVED = 1
    UNKNOWN = 2


@dataclass(frozen=True)
class Evidence:
    evidence_id: int
    kind: EvidenceKind | int
    producer: str | None
    source_version: str | None
    complete: bool
    diagnostics: tuple[str, ...] = ()
    started_at_ns: int | None = None
    finished_at_ns: int | None = None
    clock_domain: str | None = None

    def __post_init__(self):
        require_id(self.evidence_id, "Evidence ID")
        if type(self.kind) not in (int, EvidenceKind):
            raise ValueError("Evidence kind must be a recognized integer code")
        object.__setattr__(self, "kind", EvidenceKind(self.kind))
        if type(self.complete) is not bool:
            raise ValueError("Evidence completeness must be boolean")
        for value in (self.producer, self.source_version, self.clock_domain):
            if value is not None:
                if type(value) is not str or not value:
                    raise ValueError("Evidence text must be nonempty strings or None")
                value.encode("utf-8")
        if type(self.diagnostics) is not tuple:
            raise ValueError("Evidence diagnostics must be an immutable tuple")
        for diagnostic in self.diagnostics:
            if type(diagnostic) is not str or not diagnostic:
                raise ValueError("Evidence diagnostics must be nonempty strings")
            diagnostic.encode("utf-8")
        if self.complete:
            if (
                self.diagnostics
                or self.producer is None
                or self.source_version is None
                or self.kind is EvidenceKind.UNKNOWN
            ):
                raise ValueError(
                    "Complete evidence requires known provenance/version and no diagnostics"
                )
        elif not self.diagnostics:
            raise ValueError("Incomplete evidence requires diagnostics")
        if (self.started_at_ns is None) != (self.finished_at_ns is None):
            raise ValueError("Evidence requires both time-window endpoints or neither")
        if self.started_at_ns is not None and self.finished_at_ns is not None:
            for value in (self.started_at_ns, self.finished_at_ns):
                if type(value) is not int or not 0 <= value <= NULL_ID:
                    raise ValueError("Evidence timestamps must be uint64")
            if self.started_at_ns > self.finished_at_ns:
                raise ValueError("Evidence time window is reversed")
        elif self.clock_domain is not None:
            raise ValueError("Evidence clock domain requires a time window")

    @property
    def timing_known(self) -> bool:
        return self.started_at_ns is not None and self.clock_domain is not None
