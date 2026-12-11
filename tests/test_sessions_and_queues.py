import unittest

from rollback_validator.errors import RetryConflict, TableFull, WriteConcernTimeout
from rollback_validator.oplog import RetryKey
from rollback_validator.sessions import RetryStatus, SessionTable
from rollback_validator.write_concern import Waiter, WriteConcernQueue


class SessionTableTest(unittest.TestCase):
    def setUp(self):
        self.table = SessionTable(max_records=3)
        self.key = RetryKey("sess", 1)

    def test_commit_then_rollback_lifecycle(self):
        self.table.record_commit(self.key, 7, "doc", 1)
        self.assertEqual(self.table.get(self.key).status, RetryStatus.COMMITTED)
        self.table.mark_rolled_back(self.key)
        self.assertEqual(self.table.get(self.key).status, RetryStatus.ROLLED_BACK)

    def test_duplicate_commit_is_rejected(self):
        self.table.record_commit(self.key, 7, "doc", 1)
        with self.assertRaises(RetryConflict):
            self.table.record_commit(self.key, 8, "doc", 2)

    def test_hard_cap_raises_instead_of_silent_eviction(self):
        for index in range(3):
            self.table.record_commit(RetryKey("s", index), index, "d", index)
        with self.assertRaises(TableFull):
            self.table.record_commit(RetryKey("s", 9), 9, "d", 9)

    def test_tombstone_evicts_only_unknown_records(self):
        for index in range(3):
            self.table.record_commit(RetryKey("s", index), index, "d", index)
        self.table.mark_unknown(RetryKey("s", 0))
        self.table.install_tombstone(RetryKey("s", 99), "d", 1)
        self.assertNotIn(RetryKey("s", 0), self.table._records)
        self.assertEqual(
            self.table.get(RetryKey("s", 99)).status, RetryStatus.ROLLED_BACK
        )


class WriteConcernQueueTest(unittest.TestCase):
    def _waiter(self, request_id: str, failures: list[str],
                deadline: float = 10.0) -> Waiter:
        return Waiter(
            request_id=request_id, optime=1, needed=2, deadline=deadline,
            on_success=lambda _: None,
            on_fail=lambda _: failures.append(request_id),
        )

    def test_expire_invokes_failure_callback(self):
        failures = []
        queue = WriteConcernQueue(max_waiters=2)
        queue.add(self._waiter("w1", failures, deadline=1.0))
        expired = queue.expire(now=2.0)
        self.assertEqual([w.request_id for w in expired], ["w1"])
        self.assertEqual(failures, ["w1"])
        self.assertEqual(len(queue), 0)

    def test_fail_all_reports_single_error(self):
        failures = []
        queue = WriteConcernQueue(max_waiters=2)
        queue.add(self._waiter("w1", failures))
        queue.add(self._waiter("w2", failures))
        failed = queue.fail_all(WriteConcernTimeout("stepdown"))
        self.assertEqual(len(failed), 2)
        self.assertEqual(len(queue), 0)

    def test_queue_cap_is_enforced(self):
        queue = WriteConcernQueue(max_waiters=1)
        queue.add(self._waiter("w1", []))
        with self.assertRaises(TableFull):
            queue.add(self._waiter("w2", []))


if __name__ == "__main__":
    unittest.main()
