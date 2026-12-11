import unittest

from rollback_validator.errors import NoCommonPoint
from rollback_validator.oplog import (
    CappedOplog,
    DocumentStore,
    OplogEntry,
    RetryKey,
    RollbackJournal,
)


def make_entry(optime: int, doc: str = "d", value: int = 1,
               old=None, term: int = 1) -> OplogEntry:
    prev = optime - 1
    return OplogEntry(
        term=term, optime=optime, author="n0", doc_id=doc,
        new_value=value, old_value=old, session_id=None,
        txn_number=None, prev_hash=prev, entry_hash=1000 + optime,
    )


class CappedOplogTest(unittest.TestCase):
    def test_slot_reuse_evicts_oldest_entry(self):
        oplog = CappedOplog(max_entries=3)
        evicted = []
        for optime in range(1, 5):
            old = oplog.append(make_entry(optime))
            if old:
                evicted.append(old.optime)
        self.assertEqual(evicted, [1])
        self.assertEqual([e.optime for e in oplog.entries()], [2, 3, 4])

    def test_preimage_window_is_independent_of_oplog_capacity(self):
        oplog = CappedOplog(max_entries=8, preimage_capacity=3)
        for optime in range(1, 6):
            oplog.append(make_entry(optime, old=optime * 10))
        self.assertTrue(oplog.preimage_lost(1))
        self.assertTrue(oplog.preimage_lost(2))
        self.assertFalse(oplog.preimage_lost(5))
        self.assertEqual([e.optime for e in oplog.entries()], [1, 2, 3, 4, 5])

    def test_find_divergence_uses_hash_matched_common_point(self):
        local = CappedOplog(16)
        peer = CappedOplog(16)
        for optime in range(1, 4):
            entry = make_entry(optime)
            local.append(entry)
            peer.append(entry)
        local.append(make_entry(4, value=99))
        local.append(make_entry(5, value=100))
        peer.append(make_entry(6, value=200))
        peer.append(make_entry(7, value=201))
        common, divergent = local.find_divergence(peer)
        self.assertEqual(common.optime, 3)
        self.assertEqual([e.optime for e in divergent], [4, 5])

    def test_find_divergence_without_common_point_raises(self):
        local = CappedOplog(16)
        peer = CappedOplog(16)
        local.append(make_entry(1))
        peer.append(OplogEntry(
            term=1, optime=1, author="n1", doc_id="x", new_value=2,
            old_value=None, session_id=None, txn_number=None,
            prev_hash=0, entry_hash=999,
        ))
        with self.assertRaises(NoCommonPoint):
            local.find_divergence(peer)

    def test_truncate_after_returns_removed_tail(self):
        oplog = CappedOplog(16)
        for optime in range(1, 5):
            oplog.append(make_entry(optime))
        removed = oplog.truncate_after(make_entry(2))
        self.assertEqual([e.optime for e in removed], [3, 4])
        self.assertEqual([e.optime for e in oplog.entries()], [1, 2])


class RollbackJournalTest(unittest.TestCase):
    def _record(self, optime: int):
        from rollback_validator.oplog import RollbackRecord
        return RollbackRecord(
            term=1, optime=optime, author="n0", doc_id="d",
            rolled_back_value=1, restored_value=None,
            retry_key=RetryKey("s", optime),
            explainable=True, reason="test",
        )

    def test_journal_has_hard_cap(self):
        from rollback_validator.errors import RollbackOverflow

        journal = RollbackJournal(max_records=2)
        journal.write(self._record(1))
        journal.write(self._record(2))
        with self.assertRaises(RollbackOverflow):
            journal.write(self._record(3))
        self.assertEqual(len(journal), 2)


class DocumentStoreTest(unittest.TestCase):
    def test_quarantine_keeps_conflict_but_aligns_main_state(self):
        store = DocumentStore()
        store.apply(make_entry(1, doc="doc", value=99))
        store.quarantine("doc", divergent_value=99, new_value=10)
        self.assertEqual(store.get("doc"), 10)
        self.assertEqual(store.conflicts(), {"doc": (99,)})


if __name__ == "__main__":
    unittest.main()
