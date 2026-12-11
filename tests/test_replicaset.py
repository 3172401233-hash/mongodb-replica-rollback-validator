import unittest

from rollback_validator.clock import VirtualClock
from rollback_validator.conflict import ConflictKind, ConflictLedger
from rollback_validator.errors import NotWritablePrimary
from rollback_validator.member import MemberState
from rollback_validator.replicaset import Limits, ReplicaSet


def make_rs(preimage_window: int = 4, oplog_cap: int = 10) -> ReplicaSet:
    clock = VirtualClock()
    ledger = ConflictLedger(256)
    limits = Limits(
        oplog_entries=oplog_cap, preimage_window=preimage_window,
        session_records=64, wc_waiters=16, journal_records=32,
        conflicts=256,
    )
    return ReplicaSet.bootstrap(
        "shardA", ["n0", "n1", "n2"], clock,
        limits=limits, ledger=ledger,
    )


class ElectionTest(unittest.TestCase):
    def test_election_requires_majority(self):
        rs = make_rs()
        rs.partition_sides("n1")
        rs.partitions.add(frozenset({"n1", "n2"}))
        with self.assertRaises(NotWritablePrimary):
            rs.elect("n1")

    def test_partitioned_old_primary_stays_writable_until_heal(self):
        rs = make_rs()
        rs.partition_sides("n0")
        new_primary = rs.elect("n1")
        old = rs.get("n0")
        self.assertEqual(new_primary.state, MemberState.PRIMARY)
        self.assertEqual(old.state, MemberState.PRIMARY)
        self.assertTrue(old.is_writable())
        self.assertEqual(new_primary.term, 2)
        self.assertEqual(old.term, 1)


class RollbackFlowTest(unittest.TestCase):
    def test_heal_fences_old_primary_and_publishes_report(self):
        rs = make_rs(preimage_window=4, oplog_cap=32)
        rs.start_ticks()
        old = rs.get("n0")
        for index in range(1, 5):
            old.accept_write(
                f"r{index}", f"doc{index}", index, f"sess{index}", index,
                epoch=1, needed_acks=1, deadline=99, now=rs.clock.now,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        rs.clock.advance(rs.timing.heartbeat * 2)
        rs.partition_sides("n0")
        rs.elect("n1")
        divergent = old.accept_write(
            "r5", "doc1", 99, "sess5", 5, epoch=1, needed_acks=1,
            deadline=99, now=rs.clock.now,
            on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
        )
        rs.heal()
        rs.clock.advance(2.0)

        self.assertEqual(old.state, MemberState.SECONDARY)
        self.assertFalse(old.is_writable())
        report = old.rollback_report
        self.assertIsNotNone(report)
        self.assertIn(divergent.retry_key, report.retry_keys_fenced)
        # New primary carries the fence tombstone.
        self.assertTrue(
            rs.primary().sessions.get(divergent.retry_key) is not None
        )

    def test_unexplainable_entry_becomes_explicit_conflict(self):
        rs = make_rs(preimage_window=2, oplog_cap=32)
        rs.start_ticks()
        old = rs.get("n0")
        for index in range(1, 5):
            old.accept_write(
                f"r{index}", "hotdoc", index, f"sess{index}", index,
                epoch=1, needed_acks=1, deadline=99, now=rs.clock.now,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        rs.clock.advance(rs.timing.heartbeat * 2)
        rs.partition_sides("n0")
        rs.elect("n1")
        for index in range(5, 9):
            old.accept_write(
                f"r{index}", "hotdoc", index, f"sess{index}", index,
                epoch=1, needed_acks=1, deadline=99, now=rs.clock.now,
                on_wc_success=lambda _: None, on_wc_fail=lambda _: None,
            )
        rs.heal()
        rs.clock.advance(2.0)
        unexplainable = rs.ledger.of_kind(ConflictKind.UNEXPLAINABLE_WRITE)
        self.assertGreaterEqual(len(unexplainable), 1)


if __name__ == "__main__":
    unittest.main()
