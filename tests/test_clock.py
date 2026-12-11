import unittest

from rollback_validator.clock import VirtualClock


class VirtualClockTest(unittest.TestCase):
    def test_events_fire_in_due_order(self):
        clock = VirtualClock()
        order = []
        clock.schedule(0.3, lambda: order.append("c"))
        clock.schedule(0.1, lambda: order.append("a"))
        clock.schedule(0.2, lambda: order.append("b"))
        fired = clock.advance(0.5)
        self.assertEqual(fired, 3)
        self.assertEqual(order, ["a", "b", "c"])
        self.assertAlmostEqual(clock.now, 0.5)

    def test_events_due_after_advance_are_kept(self):
        clock = VirtualClock()
        hits = []
        clock.schedule(0.9, lambda: hits.append(1))
        clock.advance(0.5)
        self.assertEqual(hits, [])
        clock.advance(0.4)
        self.assertEqual(hits, [1])

    def test_run_until_condition(self):
        clock = VirtualClock()
        state = {"n": 0}
        clock.schedule(0.2, lambda: state.__setitem__("n", 1))
        ok = clock.run_until(lambda: state["n"] == 1, limit=1.0)
        self.assertTrue(ok)


if __name__ == "__main__":
    unittest.main()
