"""Replica-set orchestration: elections, partitions, replication, rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

from .clock import VirtualClock
from .conflict import ConflictLedger
from .errors import NotWritablePrimary
from .member import Member, MemberState, RollbackReport, WriteResult
from .oplog import OplogEntry, RetryKey


@dataclass
class Limits:
    """Hard memory caps required by the task statement."""

    oplog_entries: int = 64
    preimage_window: int = 32
    session_records: int = 4096
    wc_waiters: int = 1024
    journal_records: int = 512
    conflicts: int = 2048


@dataclass
class Timing:
    heartbeat: float = 0.1
    rollback_analyze: float = 0.3
    rollback_truncate: float = 0.2
    rollback_catchup: float = 1.0
    wc_default_timeout: float = 2.0


@dataclass
class ReplicaSet:
    name: str
    members: list[Member]
    clock: VirtualClock
    limits: Limits = field(default_factory=Limits)
    timing: Timing = field(default_factory=Timing)
    # partitions[frozenset({a, b})] = True means a and b cannot communicate.
    partitions: set[frozenset[str]] = field(default_factory=set)
    primary_name: Optional[str] = None
    epoch: int = 0
    term: int = 0
    recovery_started: Optional[float] = None
    recovery_finished: Optional[float] = None
    on_report: Optional[Callable[[RollbackReport], None]] = None
    _tick_scheduled: bool = False
    _global_optime: int = 0

    @classmethod
    def bootstrap(
        cls, name: str, member_names: list[str], clock: VirtualClock,
        limits: Limits | None = None, timing: Timing | None = None,
        ledger: ConflictLedger | None = None,
    ) -> "ReplicaSet":
        limits = limits or Limits()
        timing = timing or Timing()
        ledger = ledger or ConflictLedger(limits.conflicts)
        members = [
            Member(
                member_name, name,
                oplog_cap=limits.oplog_entries,
                preimage_capacity=limits.preimage_window,
                session_cap=limits.session_records,
                waiter_cap=limits.wc_waiters,
                journal_cap=limits.journal_records,
                ledger=ledger,
            )
            for member_name in member_names
        ]
        rs = cls(name=name, members=members, clock=clock,
                 limits=limits, timing=timing)
        rs.ledger = ledger
        rs.term = 1
        rs.epoch = 1
        for member in members:
            member.optime_allocator = rs._next_optime
        primary = members[0]
        primary.become_primary(rs.term, rs.epoch)
        rs.primary_name = primary.name
        return rs

    def _next_optime(self) -> int:
        self._global_optime += 1
        return self._global_optime

    @property
    def ledger(self) -> ConflictLedger:
        return self.members[0].ledger

    @ledger.setter
    def ledger(self, value: ConflictLedger) -> None:
        for member in self.members:
            member.ledger = value

    def get(self, name: str) -> Member:
        return next(m for m in self.members if m.name == name)

    def primary(self) -> Member:
        if self.primary_name is None:
            raise NotWritablePrimary(f"{self.name} has no primary")
        return self.get(self.primary_name)
    def reachable(self, a: Member, b: Member) -> bool:
        if a.name == b.name:
            return True
        return frozenset({a.name, b.name}) not in self.partitions

    def reachable_from_primary(self, member: Member) -> bool:
        if self.primary_name is None:
            return False
        return self.reachable(member, self.primary())

    def majority(self) -> int:
        return len(self.members) // 2 + 1

    def elect(self, candidate_name: str) -> Member:
        """Elect a new primary, bumping term and fencing epoch."""
        candidate = self.get(candidate_name)
        reachable_members = [
            member for member in self.members
            if self.reachable(member, candidate)
        ]
        if len(reachable_members) < self.majority():
            raise NotWritablePrimary(
                f"candidate {candidate_name} lacks a majority: "
                f"{len(reachable_members)}/{len(self.members)}"
            )
        self.term += 1
        self.epoch += 1
        for member in self.members:
            if member.name == candidate_name:
                member.become_primary(self.term, self.epoch)
            elif self.reachable(member, candidate):
                member.become_secondary(self.term)
            # Partitioned members keep their stale primary state until heal.
        self.primary_name = candidate_name
        return candidate

    def partition_sides(self, isolated: str) -> None:
        """Isolate one member from every other member."""
        for member in self.members:
            if member.name != isolated:
                self.partitions.add(frozenset({isolated, member.name}))

    def heal(self) -> None:
        """Remove all partitions and schedule the rollback sequence."""
        self.partitions.clear()
        self.recovery_started = self.clock.now
        self.clock.schedule(0.0, self._rollback_step_analyze)

    def start_ticks(self) -> None:
        if not self._tick_scheduled:
            self._tick_scheduled = True
            self.clock.schedule(self.timing.heartbeat, self._tick)

    def _tick(self) -> None:
        self._replicate()
        self._advance_commit_points()
        self._expire_waiters()
        self.clock.schedule(self.timing.heartbeat, self._tick)

    def _replicate(self) -> None:
        if self.primary_name is None:
            return
        leader = self.primary()
        for member in self.members:
            if member is leader:
                continue
            if member.state is MemberState.ROLLBACK:
                continue
            if self.reachable(member, leader):
                member.replicate_from(leader, self.clock.now)

    def _acks_for(self, entry: OplogEntry) -> int:
        leader = self.primary()
        acks = 1
        for member in self.members:
            if member is leader:
                continue
            if self.reachable(member, leader) and member.oplog.contains(
                entry.term, entry.optime
            ):
                acks += 1
        return acks

    def _advance_commit_points(self) -> None:
        if self.primary_name is None:
            return
        leader = self.primary()
        committed = leader.committed_optime
        need = self.majority()
        for entry in leader.oplog.entries():
            if entry.optime <= committed:
                continue
            if self._acks_for(entry) >= need:
                committed = entry.optime
        leader.committed_optime = committed
        for waiter in leader.waiters.satisfied(committed):
            waiter.on_success(committed)

    def _expire_waiters(self) -> None:
        for member in self.members:
            member.waiters.expire(self.clock.now)

    def submit_write(
        self,
        target: Member,
        request_id: str,
        doc_id: str,
        value: int,
        session_id: Optional[str],
        txn_number: Optional[int],
        epoch: int,
        needed_acks: int,
        on_wc_success: Callable[[int], None],
        on_wc_fail: Callable[[Exception], None],
    ) -> WriteResult:
        deadline = self.clock.now + self.timing.wc_default_timeout
        return target.accept_write(
            request_id=request_id,
            doc_id=doc_id,
            value=value,
            session_id=session_id,
            txn_number=txn_number,
            epoch=epoch,
            needed_acks=needed_acks,
            deadline=deadline,
            now=self.clock.now,
            on_wc_success=on_wc_success,
            on_wc_fail=on_wc_fail,
        )

    # ------------------------------------------------------------------
    # Rollback state machine, driven as timed virtual-clock phases.
    # ------------------------------------------------------------------

    def _rollback_step_analyze(self) -> None:
        new_primary = self.primary()
        for member in self.members:
            if member is new_primary:
                continue
            if member.state is MemberState.PRIMARY or member.fenced_term is None:
                member.fence(member.term)
                member.become_secondary(self.term)
                member.state = MemberState.ROLLBACK
        self.clock.schedule(self.timing.rollback_analyze, self._rollback_step_truncate)

    def _rollback_step_truncate(self) -> None:
        new_primary = self.primary()
        for member in self.members:
            if member.state is not MemberState.ROLLBACK:
                continue
            common, _divergent, records = member.analyze_rollback(
                new_primary, self.clock.now
            )
            member._rollback_common = common  # type: ignore[attr-defined]
            member._rollback_records = records  # type: ignore[attr-defined]
            member.truncate_branch(common)
            member.restore_preimages(records)
            member.install_fence_tombstones(records, new_primary)
        self.clock.schedule(self.timing.rollback_truncate, self._rollback_step_catchup)

    def _rollback_step_catchup(self) -> None:
        new_primary = self.primary()
        for member in self.members:
            if member.state is not MemberState.ROLLBACK:
                continue
            member.catch_up(new_primary, self.clock.now)
        self.clock.schedule(self.timing.rollback_catchup, self._rollback_step_report)

    def _rollback_step_report(self) -> None:
        new_primary = self.primary()
        for member in self.members:
            if member.rollback_report is not None:
                continue
            common = getattr(member, "_rollback_common", None)
            records = getattr(member, "_rollback_records", [])
            if common is None:
                continue
            report = member.publish_report(
                self.recovery_started or self.clock.now,
                self.clock.now,
                common,
                records,
            )
            if self.on_report is not None:
                self.on_report(report)
        self.recovery_finished = self.clock.now

    def recovery_window(self) -> Optional[float]:
        if self.recovery_started is None or self.recovery_finished is None:
            return None
        return self.recovery_finished - self.recovery_started

    def writable_members(self) -> list[Member]:
        return [m for m in self.members if m.is_writable()]

    def rolled_back_retry_keys(self) -> frozenset[RetryKey]:
        keys: set[RetryKey] = set()
        for member in self.members:
            if member.rollback_report is not None:
                keys.update(member.rollback_report.retry_keys_fenced)
        return frozenset(keys)
