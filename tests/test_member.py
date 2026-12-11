import unittest

from rollback_validator.conflict import ConflictKind, ConflictLedger
from rollback_validator.errors import (
    NotWritablePrimary,
    RetryConflict,
    StaleEpoch,
    WriteConcernTimeout,
)
from rollback_validator.member import Member, MemberState
from rollback_validator.oplog import RetryKey


def make_member(name: str = "n0", preimage_cap: int | None = None) -> Member:
    ledger = ConflictLedger(100)
    member = Member(
        name, "shardA", oplog_cap=16, session_cap=32,
        waiter_cap=8, journal_cap=16, ledger=ledger,
        preimage_capacity=preimage_cap,
    )
    member.optime_allocator = lambda counter=[0]: (
        counter.__setitem__(0, counter[0] + 1) or counter[0]
    )
    return member


class MemberWriteTest(unittest.TestCase):
    def test_secondary_rejects_writes(self):
        member = make_member()
        with self.assertRaises(NotWritablePrimary):
            member.accept_write(
                "r1", "doc", 1, None, None, epoch=1, needed_acks=1,
                deadline=10, now=0,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )

    def test_stale_epoch_is_conflict_and_error(self):
        member = make_member()
        member.become_primary(term=2, epoch=2)
        with self.assertRaises(StaleEpoch):
            member.accept_write(
                "r1", "doc", 1, None, None, epoch=1, needed_acks=1,
                deadline=10, now=0,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        self.assertEqual(
            len(member.ledger.of_kind(ConflictKind.STALE_CONNECTION)), 1
        )

    def test_fenced_primary_cannot_append_and_fails_waiters(self):
        member = make_member()
        member.become_primary(term=1, epoch=1)
        failures = []
        member.accept_write(
            "r1", "doc", 1, None, None, epoch=1, needed_acks=2,
            deadline=10, now=0,
            on_wc_success=lambda _: None,
            on_wc_fail=lambda error: failures.append(error),
        )
        member.fence(term=1)
        self.assertEqual(member.state, MemberState.ROLLBACK)
        self.assertEqual(len(failures), 1)
        self.assertIsInstance(failures[0], WriteConcernTimeout)
        with self.assertRaises(NotWritablePrimary):
            member.accept_write(
                "r2", "doc", 2, None, None, epoch=1, needed_acks=1,
                deadline=10, now=1,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        self.assertEqual(
            len(member.ledger.of_kind(ConflictKind.STALE_WRITE_CONCERN)), 1
        )

    def test_rolled_back_retry_key_is_blocked_forever(self):
        member = make_member()
        member.become_primary(term=2, epoch=2)
        key = RetryKey("sess", 1)
        member.accept_write(
            "r1", "doc", 1, "sess", 1, epoch=2, needed_acks=1,
            deadline=10, now=0,
            on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
        )
        member.sessions.mark_rolled_back(key)
        with self.assertRaises(RetryConflict):
            member.accept_write(
                "r2", "doc", 1, "sess", 1, epoch=2, needed_acks=1,
                deadline=10, now=1,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        self.assertEqual(
            len(member.ledger.of_kind(ConflictKind.RETRY_BLOCKED)), 1
        )

    def test_committed_retry_returns_cached_result_without_new_entry(self):
        member = make_member()
        member.become_primary(term=1, epoch=1)
        kwargs = dict(
            doc_id="doc", value=5, session_id="sess", txn_number=1,
            epoch=1, needed_acks=1, deadline=10, now=0,
            on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
        )
        first = member.accept_write("r1", **kwargs)
        second = member.accept_write("r2", **kwargs)
        self.assertEqual(first.optime, second.optime)
        self.assertEqual(len(member.oplog), 1)


if __name__ == "__main__":
    unittest.main()
