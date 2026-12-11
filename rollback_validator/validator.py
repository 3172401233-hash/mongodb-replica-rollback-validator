"""Rule engine mapping every task requirement to a pass/fail check."""

from __future__ import annotations

from dataclasses import dataclass, field

from .client import OutcomeState
from .conflict import ConflictKind
from .scenario import ScenarioResult


RECOVERY_BUDGET_SECONDS = 10.0
THROUGHPUT_RATIO = 0.75
P99_RATIO = 1.20


@dataclass(frozen=True)
class RuleResult:
    rule_id: str
    title: str
    passed: bool
    detail: str


@dataclass
class ValidationReport:
    results: list[RuleResult] = field(default_factory=list)

    def add(self, rule_id: str, title: str, passed: bool, detail: str) -> None:
        self.results.append(RuleResult(rule_id, title, passed, detail))

    @property
    def passed(self) -> bool:
        return all(rule.passed for rule in self.results)

    def failures(self) -> list[RuleResult]:
        return [rule for rule in self.results if not rule.passed]

    def as_dict(self) -> dict:
        return {
            "passed": self.passed,
            "rules": [
                {
                    "rule_id": rule.rule_id,
                    "title": rule.title,
                    "passed": rule.passed,
                    "detail": rule.detail,
                }
                for rule in self.results
            ],
        }


def validate(result: ScenarioResult) -> ValidationReport:
    report = ValidationReport()
    shard_a = result.shard_a()
    shard_b = result.shard_b()
    ledger = shard_a.ledger
    app = result.clients["app"]

    # R1: exactly one writable primary after the switch.
    writable = shard_a.writable_members()
    report.add(
        "R1", "single writable primary after switch",
        len(writable) == 1 and writable[0].name == "n1",
        f"writable members: {[m.name for m in writable]}",
    )

    # R2: branches converge to one identical document state.
    snapshots = {m.name: m.docs.snapshot() for m in shard_a.members}
    converged = all(snap == snapshots["n1"] for snap in snapshots.values())
    report.add(
        "R2", "replica branches fully converge",
        converged,
        f"distinct document states: {len({tuple(sorted(s.items())) for s in snapshots.values()})}",
    )

    # R3: rollback scope is explicitly reported with common point and counts.
    rb_report = shard_a.get("n0").rollback_report
    report.add(
        "R3", "rollback scope explicitly reported",
        rb_report is not None
        and rb_report.explainable + rb_report.unexplainable == len(rb_report.records)
        and len(rb_report.records) > 0,
        "no rollback report" if rb_report is None
        else f"common=({rb_report.common_term},{rb_report.common_optime}) "
             f"explainable={rb_report.explainable} "
             f"unexplainable={rb_report.unexplainable}",
    )

    # R4: acknowledged writes never disappear silently.
    rolled_back_outcomes = app.by_state(OutcomeState.ROLLED_BACK)
    conflict_outcomes = app.by_state(OutcomeState.CONFLICT)
    acknowledged = [
        o for o in app.outcomes
        if o.state in {
            OutcomeState.ACKED_LOCAL, OutcomeState.ACKED_MAJORITY,
            OutcomeState.ROLLED_BACK, OutcomeState.CONFLICT,
            OutcomeState.WC_FAILED,
        }
    ]
    silent_loss = any(
        o.state in {OutcomeState.ACKED_LOCAL, OutcomeState.ACKED_MAJORITY}
        and o.retry_key in shard_a.rolled_back_retry_keys()
        for o in app.outcomes
    )
    report.add(
        "R4", "acknowledged writes never silently disappear",
        not silent_loss and len(acknowledged) > 0,
        f"rolled_back={len(rolled_back_outcomes)} conflicts={len(conflict_outcomes)} "
        f"silent_loss={silent_loss}",
    )

    # R5: old primary and old connections cannot advance the old-term oplog.
    old = shard_a.get("n0")
    common_optime = rb_report.common_optime if rb_report else 0
    stale_entries = [
        e for e in old.oplog.entries()
        if e.term <= 1 and e.optime > common_optime
    ]
    stale_conn_conflicts = ledger.of_kind(ConflictKind.STALE_CONNECTION)
    report.add(
        "R5", "fenced old primary cannot advance old oplog",
        old.state.name != "PRIMARY"
        and not stale_entries and len(stale_conn_conflicts) >= 1,
        f"post-rollback state={old.state.name} stale-epoch rejections="
        f"{len(stale_conn_conflicts)} stale-term tail entries={len(stale_entries)}",
    )

    # R6: retries of pre-rollback transactions cannot re-commit.
    blocked = ledger.of_kind(ConflictKind.RETRY_BLOCKED)
    re_committed = any(
        app_outcome.state is OutcomeState.ACKED_MAJORITY
        and app_outcome.retry_key in shard_a.rolled_back_retry_keys()
        and not app_outcome.error
        for app_outcome in app.outcomes
    )
    report.add(
        "R6", "rolled-back retries cannot re-commit on new primary",
        len(blocked) >= 1 and not re_committed,
        f"fence blocks={len(blocked)} re-committed={re_committed}",
    )

    # R7: unexplainable writes become explicit conflicts.
    unexplainable = ledger.of_kind(ConflictKind.UNEXPLAINABLE_WRITE)
    report.add(
        "R7", "unexplainable writes enter explicit conflict state",
        len(unexplainable) >= 1
        and all(c.kind is ConflictKind.UNEXPLAINABLE_WRITE for c in unexplainable),
        f"explicit unexplainable conflicts={len(unexplainable)}",
    )

    # R8: stale write-concern requests are failed, not awaited forever.
    stale_wc = ledger.of_kind(ConflictKind.STALE_WRITE_CONCERN)
    wc_failed = app.by_state(OutcomeState.WC_FAILED)
    report.add(
        "R8", "stale write-concern requests fail explicitly",
        len(wc_failed) >= 1 and len(stale_wc) >= 0,
        f"write-concern failures={len(wc_failed)}",
    )

    # R9: recovery finishes within the 10-second budget.
    window = shard_a.recovery_window()
    report.add(
        "R9", "recovery within 10 seconds",
        window is not None and window <= RECOVERY_BUDGET_SECONDS,
        f"recovery window={window:.3f}s budget={RECOVERY_BUDGET_SECONDS}s",
    )

    # R10: post-heal throughput keeps at least 75% of baseline.
    ratio = (
        result.post_heal.throughput() / result.baseline.throughput()
        if result.baseline.throughput() else 0.0
    )
    report.add(
        "R10", "throughput >= 75% of baseline",
        ratio >= THROUGHPUT_RATIO,
        f"baseline={result.baseline.throughput():.2f}/s "
        f"post-heal={result.post_heal.throughput():.2f}/s ratio={ratio:.2f}",
    )

    # R11: P99 latency increase stays within 20%.
    base_p99 = result.baseline.latency.p99()
    post_p99 = result.post_heal.latency.p99()
    p99_ratio = post_p99 / base_p99 if base_p99 else 0.0
    report.add(
        "R11", "P99 latency increase <= 20%",
        p99_ratio <= P99_RATIO,
        f"baseline P99={base_p99:.3f}s post-heal P99={post_p99:.3f}s "
        f"ratio={p99_ratio:.2f}",
    )

    # R12: every bounded resource stays below its hard cap.
    within_caps = result.memory.all_within_caps()
    peaks = result.memory.peaks()
    report.add(
        "R12", "all bounded resources respect hard caps",
        within_caps,
        f"peaks={peaks}",
    )

    # R13: unaffected shard keeps serving without interruption.
    neighbor = result.clients["neighbor"]
    neighbor_failures = [
        o for o in neighbor.outcomes if o.state is OutcomeState.REJECTED
    ]
    neighbor_primary = shard_b.primary()
    report.add(
        "R13", "unaffected shard serves normally",
        len(neighbor_failures) == 0
        and neighbor_primary.name == "n0"
        and neighbor_primary.term == 1,
        f"neighbor writes={len(neighbor.outcomes)} "
        f"failures={len(neighbor_failures)} term={neighbor_primary.term}",
    )

    return report
