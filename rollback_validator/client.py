"""Application client with retryable sessions and two-branch outcome log."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional

from .errors import ValidatorError
from .oplog import RetryKey
from .replicaset import ReplicaSet


class OutcomeState(Enum):
    ACKED_LOCAL = "acked_local"
    ACKED_MAJORITY = "acked_majority"
    WC_FAILED = "write_concern_failed"
    REJECTED = "rejected"
    ROLLED_BACK = "rolled_back"
    CONFLICT = "conflict"


@dataclass
class Outcome:
    request_id: str
    branch: str
    state: OutcomeState
    optime: Optional[int]
    term: Optional[int]
    doc_id: str
    value: int
    retry_key: Optional[RetryKey]
    error: Optional[str] = None


@dataclass
class Connection:
    client_id: str
    primary_name: str
    epoch: int
    term: int
    stale: bool = False


@dataclass
class Client:
    client_id: str
    rs: ReplicaSet
    branch: str
    outcomes: list[Outcome] = field(default_factory=list)
    connections: list[Connection] = field(default_factory=list)
    _request_seq: int = 0
    _pending: dict[str, Outcome] = field(default_factory=dict)

    def open_connection(self) -> Connection:
        primary = self.rs.primary()
        conn = Connection(
            self.client_id, primary.name, primary.epoch, primary.term
        )
        self.connections.append(conn)
        return conn

    def mark_stale(self, conn: Connection) -> None:
        conn.stale = True

    def rehandshake(self, conn: Connection) -> Connection:
        primary = self.rs.primary()
        conn.primary_name = primary.name
        conn.epoch = primary.epoch
        conn.term = primary.term
        conn.stale = False
        return conn

    def _next_request_id(self) -> str:
        self._request_seq += 1
        return f"{self.client_id}-req-{self._request_seq}"

    def _record(self, outcome: Outcome) -> None:
        self.outcomes.append(outcome)

    def _wc_success(self, request_id: str) -> Callable[[int], None]:
        def callback(committed_optime: int) -> None:
            outcome = self._pending.pop(request_id, None)
            if outcome is None:
                return
            outcome.state = OutcomeState.ACKED_MAJORITY
        return callback

    def _wc_fail(self, request_id: str) -> Callable[[Exception], None]:
        def callback(error: Exception) -> None:
            outcome = self._pending.pop(request_id, None)
            if outcome is None:
                return
            outcome.state = OutcomeState.WC_FAILED
            outcome.error = str(error)
        return callback

    def write(
        self,
        conn: Connection,
        doc_id: str,
        value: int,
        session_id: Optional[str] = None,
        txn_number: Optional[int] = None,
        needed_acks: int = 1,
    ) -> Outcome:
        """Submit one write and retain its branch-local outcome."""
        request_id = self._next_request_id()
        key = RetryKey(session_id, txn_number) if session_id else None
        target = self.rs.get(conn.primary_name)
        try:
            result = self.rs.submit_write(
                target=target,
                request_id=request_id,
                doc_id=doc_id,
                value=value,
                session_id=session_id,
                txn_number=txn_number,
                epoch=conn.epoch,
                needed_acks=needed_acks,
                on_wc_success=self._wc_success(request_id),
                on_wc_fail=self._wc_fail(request_id),
            )
        except ValidatorError as error:
            state = (
                OutcomeState.CONFLICT
                if error.__class__.__name__ in {
                    "RetryConflict", "UnexplainableWrite",
                    "RollbackOverflow", "NoCommonPoint",
                }
                else OutcomeState.REJECTED
            )
            outcome = Outcome(
                request_id, self.branch, state, None, target.term,
                doc_id, value, key, str(error),
            )
            self._record(outcome)
            return outcome

        state = (
            OutcomeState.ACKED_MAJORITY
            if not result.pending
            else OutcomeState.ACKED_LOCAL
        )
        outcome = Outcome(
            request_id, self.branch, state, result.optime, result.term,
            doc_id, value, result.retry_key,
        )
        if result.pending:
            self._pending[request_id] = outcome
        self._record(outcome)
        return outcome

    def retry_write(
        self,
        conn: Connection,
        original: Outcome,
        needed_acks: int = 1,
    ) -> Outcome:
        """Re-send a previously acknowledged write using its retry key."""
        if original.retry_key is None:
            raise ValueError("only retryable-session writes can be retried")
        return self.write(
            conn,
            original.doc_id,
            original.value,
            session_id=original.retry_key.session_id,
            txn_number=original.retry_key.txn_number,
            needed_acks=needed_acks,
        )

    def reconcile_rollback(
        self, fenced_keys: frozenset[RetryKey], unexplainable_keys: frozenset[RetryKey]
    ) -> None:
        """Mark branch outcomes whose writes were rolled back or conflicted."""
        for outcome in self.outcomes:
            if outcome.retry_key is None or outcome.retry_key not in fenced_keys:
                continue
            if outcome.state in {
                OutcomeState.REJECTED, OutcomeState.CONFLICT,
                OutcomeState.WC_FAILED,
            }:
                continue
            if outcome.retry_key in unexplainable_keys:
                outcome.state = OutcomeState.CONFLICT
                outcome.error = "rolled-back write lost its preimage"
            else:
                outcome.state = OutcomeState.ROLLED_BACK
                outcome.error = "write rolled back after partition healing"

    def pending_count(self) -> int:
        return len(self._pending)

    def by_state(self, state: OutcomeState) -> list[Outcome]:
        return [o for o in self.outcomes if o.state is state]
