"""Bounded session/retry table that drives the rollback retry fence."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum

from .errors import RetryConflict, TableFull
from .oplog import RetryKey


class RetryStatus(Enum):
    """Lifecycle of a retryable write inside the session table."""

    COMMITTED = "committed"
    ROLLED_BACK = "rolled_back"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class SessionRecord:
    key: RetryKey
    status: RetryStatus
    optime: int
    result_doc: str
    result_value: int


class SessionTable:
    """Fixed-capacity LRU table.

    Entries never disappear silently: when the table is full the caller gets
    :class:`TableFull`, which the replica turns into backpressure rather than
    overwriting an active retry record.
    """

    def __init__(self, max_records: int) -> None:
        self.max_records = max_records
        self._records: OrderedDict[RetryKey, SessionRecord] = OrderedDict()

    def record_commit(self, key: RetryKey, optime: int, doc: str, value: int) -> None:
        if key in self._records:
            raise RetryConflict(f"{key} is already present in the retry table")
        if len(self._records) >= self.max_records:
            raise TableFull("session retry table is full; apply backpressure")
        self._records[key] = SessionRecord(key, RetryStatus.COMMITTED, optime, doc, value)

    def mark_rolled_back(self, key: RetryKey) -> None:
        existing = self._records.get(key)
        if existing is None:
            return
        self._records[key] = SessionRecord(
            key, RetryStatus.ROLLED_BACK, existing.optime,
            existing.result_doc, existing.result_value,
        )
        self._records.move_to_end(key)

    def mark_unknown(self, key: RetryKey) -> None:
        existing = self._records.get(key)
        if existing is None:
            return
        self._records[key] = SessionRecord(
            key, RetryStatus.UNKNOWN, existing.optime,
            existing.result_doc, existing.result_value,
        )
        self._records.move_to_end(key)

    def install_tombstone(
        self, key: RetryKey, doc: str, value: int, max_records: int | None = None
    ) -> None:
        """Install a ROLLED_BACK tombstone, evicting only LRU unknown records."""
        cap = self.max_records if max_records is None else max_records
        if key in self._records:
            self.mark_rolled_back(key)
            return
        if len(self._records) >= cap:
            for existing_key, record in self._records.items():
                if record.status is RetryStatus.UNKNOWN:
                    del self._records[existing_key]
                    break
            else:
                raise TableFull("cannot install rollback tombstone: table pinned")
        self._records[key] = SessionRecord(key, RetryStatus.ROLLED_BACK, 0, doc, value)

    def get(self, key: RetryKey) -> SessionRecord | None:
        record = self._records.get(key)
        if record is not None:
            self._records.move_to_end(key)
        return record

    def contains(self, key: RetryKey) -> bool:
        return key in self._records

    def rolled_back_keys(self) -> frozenset[RetryKey]:
        return frozenset(
            key for key, record in self._records.items()
            if record.status is RetryStatus.ROLLED_BACK
        )

    def __len__(self) -> int:
        return len(self._records)
