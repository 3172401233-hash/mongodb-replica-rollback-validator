"""Explicit conflict ledger: unexplainable and rolled-back writes live here."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .errors import FatalDivergence
from .oplog import OplogEntry, RetryKey


class ConflictKind(Enum):
    ROLLED_BACK_ACKED = "rolled_back_acked_write"
    UNEXPLAINABLE_WRITE = "unexplainable_write"
    RETRY_BLOCKED = "retry_commit_blocked"
    STALE_WRITE_CONCERN = "stale_write_concern"
    STALE_CONNECTION = "stale_connection_epoch"


@dataclass(frozen=True)
class Conflict:
    kind: ConflictKind
    shard: str
    detail: str
    term: int
    optime: int
    retry_key: RetryKey | None = None


@dataclass
class ConflictLedger:
    """Bounded ledger; overflow is a fatal, loudly reported condition."""

    max_conflicts: int
    _conflicts: list[Conflict] = field(default_factory=list)

    def record(
        self,
        kind: ConflictKind,
        shard: str,
        detail: str,
        term: int,
        optime: int,
        retry_key: RetryKey | None = None,
    ) -> Conflict:
        if len(self._conflicts) >= self.max_conflicts:
            raise FatalDivergence("conflict ledger overflow; cluster halts")
        conflict = Conflict(kind, shard, detail, term, optime, retry_key)
        self._conflicts.append(conflict)
        return conflict

    def record_from_entry(
        self, kind: ConflictKind, shard: str, entry: OplogEntry, detail: str
    ) -> Conflict:
        return self.record(
            kind, shard, detail, entry.term, entry.optime, entry.retry_key
        )

    def all(self) -> tuple[Conflict, ...]:
        return tuple(self._conflicts)

    def of_kind(self, kind: ConflictKind) -> tuple[Conflict, ...]:
        return tuple(c for c in self._conflicts if c.kind is kind)

    def __len__(self) -> int:
        return len(self._conflicts)
