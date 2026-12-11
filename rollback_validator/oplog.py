"""Capped oplog, rollback journal and the document store they mutate."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional
from collections import OrderedDict

from .errors import NoCommonPoint, RollbackOverflow


@dataclass(frozen=True)
class RetryKey:
    """Stable identifier for a retryable write (session id + txn number)."""

    session_id: str
    txn_number: int


@dataclass(frozen=True)
class OplogEntry:
    """One replicated write with the hash chain needed for rollback audits."""

    term: int
    optime: int
    author: str
    doc_id: str
    new_value: int
    old_value: Optional[int]
    session_id: Optional[str]
    txn_number: Optional[int]
    prev_hash: int
    entry_hash: int
    is_tombstone: bool = False

    @property
    def retry_key(self) -> Optional[RetryKey]:
        if self.session_id is None or self.txn_number is None:
            return None
        return RetryKey(self.session_id, self.txn_number)


@dataclass
class RollbackRecord:
    """Materialised rollback record describing one divergent branch entry."""

    term: int
    optime: int
    author: str
    doc_id: str
    rolled_back_value: int
    restored_value: Optional[int]
    retry_key: Optional[RetryKey]
    explainable: bool
    reason: str


class CappedOplog:
    """Fixed-capacity oplog that reuses slots and destroys overwritten history.

    The oplog itself is append-only until capacity is reached.  Preimages live
    in a separate, smaller fixed window (modelling the preimage collection),
    so an entry can remain in the oplog while its preimage has already been
    reused.  That mismatch is the record-reuse condition that turns a rollback
    into an explicit conflict.
    """

    def __init__(self, max_entries: int, preimage_capacity: int | None = None) -> None:
        self.max_entries = max_entries
        self.preimage_capacity = (
            max_entries if preimage_capacity is None else preimage_capacity
        )
        self._entries: list[OplogEntry] = []
        self._preimages: "OrderedDict[int, Optional[int]]" = OrderedDict()
        self._lost_preimages: set[int] = set()

    def append(self, entry: OplogEntry) -> Optional[OplogEntry]:
        """Append an entry, returning the evicted entry when a slot is reused."""
        evicted: Optional[OplogEntry] = None
        if len(self._entries) >= self.max_entries:
            evicted = self._entries.pop(0)
        self._entries.append(entry)
        self._preimages[entry.optime] = entry.old_value
        self._preimages.move_to_end(entry.optime)
        while len(self._preimages) > self.preimage_capacity:
            lost_optime, _ = self._preimages.popitem(last=False)
            self._lost_preimages.add(lost_optime)
        return evicted

    def entries(self) -> tuple[OplogEntry, ...]:
        return tuple(self._entries)

    def tail_optime(self) -> int:
        return self._entries[-1].optime if self._entries else 0

    def contains(self, term: int, optime: int) -> bool:
        return any(e.term == term and e.optime == optime for e in self._entries)

    def find_divergence(self, peer: "CappedOplog") -> tuple[OplogEntry, list[OplogEntry]]:
        """Return ``(common_point, divergent_entries)`` against ``peer``.

        The common point is the newest entry whose term/optime and hash both
        match.  Entries after it on this oplog form the divergent branch.
        """
        peer_index = {(e.term, e.optime): e for e in peer.entries()}
        for entry in reversed(self._entries):
            peer_entry = peer_index.get((entry.term, entry.optime))
            if peer_entry is not None and peer_entry.entry_hash == entry.entry_hash:
                index = self._entries.index(entry)
                return entry, list(self._entries[index + 1:])
        raise NoCommonPoint("no retained common point; manual resync required")

    def truncate_after(self, common: OplogEntry) -> list[OplogEntry]:
        """Cut every entry after ``common`` and return the removed tail."""
        index = next(
            i for i, entry in enumerate(self._entries)
            if entry.term == common.term and entry.optime == common.optime
        )
        removed = self._entries[index + 1:]
        self._entries = self._entries[:index + 1]
        return removed

    def preimage_available(self, optime: int) -> bool:
        return optime in self._preimages

    def preimage_lost(self, optime: int) -> bool:
        """True when the oplog slot (and its preimage) was reused."""
        return optime in self._lost_preimages and optime not in self._preimages

    def append_all(self, entries: list[OplogEntry]) -> list[OplogEntry]:
        evicted: list[OplogEntry] = []
        for entry in entries:
            old = self.append(entry)
            if old is not None:
                evicted.append(old)
        return evicted

    def __len__(self) -> int:
        return len(self._entries)


class RollbackJournal:
    """Bounded, append-only materialisation of rollback records."""

    def __init__(self, max_records: int) -> None:
        self.max_records = max_records
        self._records: list[RollbackRecord] = []

    def write(self, record: RollbackRecord) -> None:
        if len(self._records) >= self.max_records:
            raise RollbackOverflow("rollback journal capacity exhausted")
        self._records.append(record)

    def records(self) -> tuple[RollbackRecord, ...]:
        return tuple(self._records)

    def explainable(self) -> tuple[RollbackRecord, ...]:
        return tuple(r for r in self._records if r.explainable)

    def unexplainable(self) -> tuple[RollbackRecord, ...]:
        return tuple(r for r in self._records if not r.explainable)

    def retry_keys(self) -> frozenset[RetryKey]:
        return frozenset(r.retry_key for r in self._records if r.retry_key)

    def __len__(self) -> int:
        return len(self._records)


class DocumentStore:
    """In-memory document state with application counts per (doc, value)."""

    def __init__(self) -> None:
        self._values: dict[str, int] = {}
        self._apply_counts: dict[tuple[str, int], int] = {}
        self._conflict_values: dict[str, list[int]] = {}

    def apply(self, entry: OplogEntry) -> None:
        self._values[entry.doc_id] = entry.new_value
        key = (entry.doc_id, entry.new_value)
        self._apply_counts[key] = self._apply_counts.get(key, 0) + 1

    def restore(self, doc_id: str, value: Optional[int]) -> None:
        if value is None:
            self._values.pop(doc_id, None)
        else:
            self._values[doc_id] = value

    def quarantine(self, doc_id: str, divergent_value: int, new_value: int) -> None:
        """Move an unexplainable divergent value into the conflict area."""
        self._values[doc_id] = new_value
        self._conflict_values.setdefault(doc_id, []).append(divergent_value)

    def conflicts(self) -> dict[str, tuple[int, ...]]:
        return {doc: tuple(values) for doc, values in self._conflict_values.items()}

    def get(self, doc_id: str) -> Optional[int]:
        return self._values.get(doc_id)

    def apply_count(self, doc_id: str, value: int) -> int:
        return self._apply_counts.get((doc_id, value), 0)

    def snapshot(self) -> dict[str, int]:
        return dict(self._values)
