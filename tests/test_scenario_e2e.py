import unittest

from rollback_validator.client import OutcomeState
from rollback_validator.conflict import ConflictKind
from rollback_validator.scenario import (
    FaultInjection,
    ScenarioConfig,
    run_scenario,
)
from rollback_validator.validator import (
    P99_RATIO,
    RECOVERY_BUDGET_SECONDS,
    THROUGHPUT_RATIO,
    validate,
)


class HappyPathTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = run_scenario(ScenarioConfig())
        cls.report = validate(cls.result)

    def test_all_rules_pass(self):
        failures = [
            f"{rule.rule_id}: {rule.detail}"
            for rule in self.report.failures()
        ]
        self.assertTrue(self.report.passed, msg="; ".join(failures))

    def test_rollback_report_covers_every_divergent_write(self):
        report = self.result.shard_a().get("n0").rollback_report
        self.assertIsNotNone(report)
        self.assertGreater(report.explainable, 0)
        self.assertGreater(report.unexplainable, 0)
        self.assertEqual(
            report.explainable + report.unexplainable, len(report.records)
        )

    def test_both_branches_are_retained_with_terminal_states(self):
        app = self.result.clients["app"]
        self.assertGreater(len(app.by_state(OutcomeState.ROLLED_BACK)), 0)
        self.assertGreater(len(app.by_state(OutcomeState.CONFLICT)), 0)
        self.assertGreater(len(app.by_state(OutcomeState.WC_FAILED)), 0)

    def test_retry_of_rolled_back_transaction_is_blocked(self):
        blocked = self.result.shard_a().ledger.of_kind(
            ConflictKind.RETRY_BLOCKED
        )
        self.assertGreaterEqual(len(blocked), 1)

    def test_slo_numbers_meet_budgets(self):
        rs = self.result.shard_a()
        self.assertIsNotNone(rs.recovery_window())
        self.assertLessEqual(rs.recovery_window(), RECOVERY_BUDGET_SECONDS)
        ratio = (
            self.result.post_heal.throughput()
            / self.result.baseline.throughput()
        )
        self.assertGreaterEqual(ratio, THROUGHPUT_RATIO)
        p99_ratio = (
            self.result.post_heal.latency.p99()
            / self.result.baseline.latency.p99()
        )
        self.assertLessEqual(p99_ratio, P99_RATIO)

    def test_memory_gauges_never_exceed_caps(self):
        self.assertTrue(self.result.memory.all_within_caps())

    def test_neighbor_shard_is_untouched(self):
        neighbor = self.result.clients["neighbor"]
        self.assertFalse(
            any(o.state is OutcomeState.REJECTED for o in neighbor.outcomes)
        )
        self.assertEqual(self.result.shard_b().primary().term, 1)

    def test_no_acknowledged_write_disappears_silently(self):
        app = self.result.clients["app"]
        terminal = {
            OutcomeState.ACKED_MAJORITY,
            OutcomeState.ROLLED_BACK,
            OutcomeState.CONFLICT,
            OutcomeState.WC_FAILED,
            OutcomeState.REJECTED,
        }
        for outcome in app.outcomes:
            self.assertIn(outcome.state, terminal)
        fenced = self.result.shard_a().rolled_back_retry_keys()
        for outcome in app.outcomes:
            if outcome.retry_key in fenced and outcome.error:
                self.assertIn(
                    outcome.state,
                    {OutcomeState.ROLLED_BACK, OutcomeState.CONFLICT,
                     OutcomeState.WC_FAILED},
                )


class NegativeInjectionTest(unittest.TestCase):
    def test_dual_primary_fault_fails_single_primary_rule(self):
        result = run_scenario(
            ScenarioConfig(), FaultInjection(dual_primary_after_heal=True)
        )
        report = validate(result)
        self.assertFalse(report.passed)
        rule = next(rule for rule in report.results if rule.rule_id == "R1")
        self.assertFalse(rule.passed)

    def test_skip_fence_fault_allows_recommit_and_fails_retry_rule(self):
        result = run_scenario(
            ScenarioConfig(), FaultInjection(skip_fence_tombstones=True)
        )
        report = validate(result)
        rule = next(rule for rule in report.results if rule.rule_id == "R6")
        self.assertFalse(rule.passed)

    def test_slow_recovery_fault_breaches_ten_second_budget(self):
        result = run_scenario(
            ScenarioConfig(),
            FaultInjection(slow_recovery_seconds=12.0),
        )
        report = validate(result)
        rule = next(rule for rule in report.results if rule.rule_id == "R9")
        self.assertFalse(rule.passed)

    def test_old_primary_append_fault_leaves_stale_term_entries(self):
        result = run_scenario(
            ScenarioConfig(),
            FaultInjection(allow_old_primary_appends=True),
        )
        report = validate(result)
        rule = next(rule for rule in report.results if rule.rule_id == "R5")
        self.assertFalse(rule.passed)

    def test_suppressed_conflict_fault_hides_unexplainable_writes(self):
        result = run_scenario(
            ScenarioConfig(),
            FaultInjection(suppress_conflict_recording=True),
        )
        report = validate(result)
        rule = next(rule for rule in report.results if rule.rule_id == "R7")
        self.assertFalse(rule.passed)


if __name__ == "__main__":
    unittest.main()
