"""Replica-set member state machine: fencing, writes and rollback."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Callable, Optional

from .conflict import ConflictKind, ConflictLedger
from .errors import (
    NotWritablePrimary,
    RetryConflict,
    StaleEpoch,
    StaleTermWrite,
    WriteConcernTimeout,
)
from .oplog import (
    CappedOplog,
    DocumentStore,
    OplogEntry,
    RollbackJournal,
    RollbackRecord,
    RetryKey,
)
from .sessions import RetryStatus, SessionTable
from .write_concern import Waiter, WriteConcernQueue


class MemberState(Enum):
    PRIMARY = "primary"
    SECONDARY = "secondary"
    ROLLBACK = "rollback"


@dataclass
class WriteResult:
    request_id: str
    optime: int
    term: int
    doc_id: str
    value: int
    retry_key: Optional[RetryKey]
    pending: bool


@dataclass
class RollbackReport:
    member: str
    shard: str
    started_at: float
    finished_at: float
    common_term: int
    common_optime: int
    records: tuple[RollbackRecord, ...]
    explainable: int
    unexplainable: int
    retry_keys_fenced: frozenset[RetryKey]

    @property
    def duration(self) -> float:
        return self.finished_at - self.started_at


def _hash_chain(prev_hash: int, term: int, optime: int, doc_id: str, value: int) -> int:
    payload = f"{prev_hash}|{term}|{optime}|{doc_id}|{value}"
    checksum = 0
    for char in payload:
        checksum = (checksum * 131 + ord(char)) & 0xFFFFFFFF
    return checksum


class Member:
    """A single replica with its own oplog, session table and waiters."""

    def __init__(
        self,
        name: str,
        shard: str,
        oplog_cap: int,
        session_cap: int,
        waiter_cap: int,
        journal_cap: int,
        ledger: ConflictLedger,
        preimage_capacity: int | None = None,
    ) -> None:
        self.name = name
        self.shard = shard
        self.state = MemberState.SECONDARY
        self.term = 0
        self.epoch = 0
        self.fenced_term: Optional[int] = None
        self.oplog = CappedOplog(oplog_cap, preimage_capacity)
        self.sessions = SessionTable(session_cap)
        self.waiters = WriteConcernQueue(waiter_cap)
        self.journal = RollbackJournal(journal_cap)
        self.docs = DocumentStore()
        self.committed_optime = 0
        self.ledger = ledger
        self.rollback_report: Optional[RollbackReport] = None
        self.optime_allocator: Optional[Callable[[], int]] = None
        self.suppress_conflicts = False

    def become_primary(self, term: int, epoch: int) -> None:
        self.state = MemberState.PRIMARY
        self.term = term
        self.epoch = epoch
        self.fenced_term = None

    def become_secondary(self, term: int) -> None:
        self.state = MemberState.SECONDARY
        self.term = term

    def is_writable(self) -> bool:
        return self.state is MemberState.PRIMARY and self.fenced_term is None

    def check_connection(self, epoch: int) -> None:
        if epoch != self.epoch:
            self.ledger.record(
                ConflictKind.STALE_CONNECTION,
                self.shard,
                f"{self.name} rejected connection epoch {epoch} "
                f"(current {self.epoch})",
                self.term,
                self.oplog.tail_optime(),
            )
            raise StaleEpoch(f"epoch {epoch} superseded by {self.epoch}")

    def fence(self, term: int) -> None:
        """Freeze the old primary: no further oplog growth in its term."""
        self.fenced_term = term
        self.state = MemberState.ROLLBACK
        for waiter in list(self.waiters._waiters.values()):
            self.ledger.record(
                ConflictKind.STALE_WRITE_CONCERN,
                self.shard,
                f"write-concern waiter {waiter.request_id} aborted by term {term} fence",
                term,
                waiter.optime,
            )
        self.waiters.fail_all(
            WriteConcernTimeout(
                f"primary stepped down in term {term}; write concern aborted"
            )
        )

    def allocate_optime(self) -> int:
        if self.optime_allocator is None:
            raise RuntimeError("member has no cluster-wide optime allocator")
        return self.optime_allocator()

    def accept_write(
        self,
        request_id: str,
        doc_id: str,
        value: int,
        session_id: Optional[str],
        txn_number: Optional[int],
        epoch: int,
        needed_acks: int,
        deadline: float,
        now: float,
        on_wc_success: Callable[[int], None],
        on_wc_fail: Callable[[Exception], None],
    ) -> WriteResult:
        """Validate and append a write, enforcing every fencing rule."""
        if not self.is_writable():
            raise NotWritablePrimary(f"{self.name} is not a writable primary")
        self.check_connection(epoch)
        if self.fenced_term is not None:
            raise StaleTermWrite(f"term {self.term} is fenced on {self.name}")

        key: Optional[RetryKey] = None
        if session_id is not None and txn_number is not None:
            key = RetryKey(session_id, txn_number)
            record = self.sessions.get(key)
            if record is not None:
                if record.status is RetryStatus.ROLLED_BACK:
                    self.ledger.record(
                        ConflictKind.RETRY_BLOCKED,
                        self.shard,
                        f"retry {key} blocked by rollback fence "
                        f"(doc {record.result_doc})",
                        self.term,
                        self.oplog.tail_optime(),
                        key,
                    )
                    raise RetryConflict(f"{key} rolled back; re-commit forbidden")
                if record.status is RetryStatus.COMMITTED:
                    return WriteResult(
                        request_id, record.optime, self.term,
                        record.result_doc, record.result_value, key, False,
                    )

        old_value = self.docs.get(doc_id)
        optime = self.allocate_optime()
        prev_hash = self.oplog.entries()[-1].entry_hash if self.oplog.entries() else 0
        entry = OplogEntry(
            term=self.term,
            optime=optime,
            author=self.name,
            doc_id=doc_id,
            new_value=value,
            old_value=old_value,
            session_id=session_id,
            txn_number=txn_number,
            prev_hash=prev_hash,
            entry_hash=_hash_chain(prev_hash, self.term, optime, doc_id, value),
        )
        self.oplog.append(entry)
        self.docs.apply(entry)
        if key is not None:
            self.sessions.record_commit(key, optime, doc_id, value)

        pending = False
        if needed_acks > 1:
            self.waiters.add(
                Waiter(request_id, optime, needed_acks, deadline,
                       on_wc_success, on_wc_fail)
            )
            pending = True
        return WriteResult(request_id, optime, self.term, doc_id, value, key, pending)

    def replicate_from(self, leader: "Member", now: float) -> list[OplogEntry]:
        """Pull every leader entry newer than the local tail."""
        known = {(e.term, e.optime) for e in self.oplog.entries()}
        applied: list[OplogEntry] = []
        for entry in leader.oplog.entries():
            if (entry.term, entry.optime) not in known:
                self.oplog.append(entry)
                self.docs.apply(entry)
                if entry.retry_key is not None:
                    if not self.sessions.contains(entry.retry_key):
                        self.sessions.record_commit(
                            entry.retry_key, entry.optime,
                            entry.doc_id, entry.new_value,
                        )
                applied.append(entry)
        self.committed_optime = min(
            leader.committed_optime, self.oplog.tail_optime()
        ) if leader.committed_optime else self.committed_optime
        return applied

    def analyze_rollback(
        self, new_primary: "Member", now: float
    ) -> tuple[OplogEntry, list[OplogEntry], list[RollbackRecord]]:
        """Find the common point and classify every divergent entry."""
        common, divergent = self.oplog.find_divergence(new_primary.oplog)
        records: list[RollbackRecord] = []
        for entry in divergent:
            preimage_lost = self.oplog.preimage_lost(entry.optime)
            explainable = not preimage_lost
            if explainable:
                reason = f"preimage {entry.old_value} available"
                restored = entry.old_value
            else:
                reason = "preimage lost to capped-oplog slot reuse"
                restored = None
                if not self.suppress_conflicts:
                    self.ledger.record_from_entry(
                        ConflictKind.UNEXPLAINABLE_WRITE,
                        self.shard,
                        entry,
                        f"{entry.doc_id}: {reason}",
                    )
            record = RollbackRecord(
                term=entry.term,
                optime=entry.optime,
                author=entry.author,
                doc_id=entry.doc_id,
                rolled_back_value=entry.new_value,
                restored_value=restored,
                retry_key=entry.retry_key,
                explainable=explainable,
                reason=reason,
            )
            self.journal.write(record)
            records.append(record)
            if self.suppress_conflicts:
                continue
            if explainable:
                self.ledger.record_from_entry(
                    ConflictKind.ROLLED_BACK_ACKED,
                    self.shard,
                    entry,
                    f"{entry.doc_id}: {reason}",
                )
        return common, divergent, records

    def truncate_branch(self, common: OplogEntry) -> list[OplogEntry]:
        removed = self.oplog.truncate_after(common)
        for entry in removed:
            if entry.retry_key is not None:
                if self.oplog.preimage_available(entry.optime):
                    self.sessions.mark_rolled_back(entry.retry_key)
                else:
                    self.sessions.mark_unknown(entry.retry_key)
        return removed

    def restore_preimages(self, records: list[RollbackRecord]) -> None:
        for record in records:
            if record.explainable:
                self.docs.restore(record.doc_id, record.restored_value)
            else:
                # The divergent value cannot be reconstructed; align the main
                # document state with the authoritative branch while preserving
                # the divergent value as an explicit conflict for resolution.
                self.docs.restore(record.doc_id, None)

    def install_fence_tombstones(
        self, records: list[RollbackRecord], new_primary: "Member"
    ) -> None:
        """Publish rollback tombstones on the new primary's retry table."""
        for record in records:
            if record.retry_key is None:
                continue
            new_primary.sessions.install_tombstone(
                record.retry_key,
                record.doc_id,
                record.rolled_back_value,
            )

    def catch_up(self, new_primary: "Member", now: float) -> list[OplogEntry]:
        # Before replicating, quarantine any unexplainable divergent values so
        # the main document state converges while the conflict stays explicit.
        for record in getattr(self, "_rollback_records", []):
            if not record.explainable:
                authoritative = new_primary.docs.get(record.doc_id)
                if authoritative is not None:
                    self.docs.quarantine(
                        record.doc_id, record.rolled_back_value, authoritative
                    )
        applied = self.replicate_from(new_primary, now)
        self.committed_optime = new_primary.committed_optime
        self.state = MemberState.SECONDARY
        self.fenced_term = None
        return applied

    def publish_report(
        self, started_at: float, finished_at: float,
        common: OplogEntry, records: list[RollbackRecord],
    ) -> RollbackReport:
        report = RollbackReport(
            member=self.name,
            shard=self.shard,
            started_at=started_at,
            finished_at=finished_at,
            common_term=common.term,
            common_optime=common.optime,
            records=tuple(records),
            explainable=sum(1 for r in records if r.explainable),
            unexplainable=sum(1 for r in records if not r.explainable),
            retry_keys_fenced=frozenset(
                r.retry_key for r in records if r.retry_key is not None
            ),
        )
        self.rollback_report = report
        return report
