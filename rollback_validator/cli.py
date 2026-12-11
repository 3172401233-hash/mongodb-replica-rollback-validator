"""Command-line entry point for the rollback validator."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from .scenario import FaultInjection, ScenarioConfig, run_scenario
from .validator import validate


def _fault_from_args(args: argparse.Namespace) -> FaultInjection:
    return FaultInjection(
        dual_primary_after_heal=args.dual_primary_fault,
        allow_old_primary_appends=args.old_primary_append_fault,
        skip_fence_tombstones=args.skip_fence_fault,
        slow_recovery_seconds=args.slow_recovery_fault,
        suppress_conflict_recording=args.suppress_conflict_fault,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rollback-validator",
        description="Simulate a replica-set partition and validate rollback rules",
    )
    parser.add_argument("--json", dest="json_path", default=None,
                        help="write the full validation report as JSON")
    parser.add_argument("--dual-primary-fault", action="store_true",
                        help="negative test: leave two writable primaries after heal")
    parser.add_argument("--old-primary-append-fault", action="store_true",
                        help="negative test: let the fenced old primary keep appending")
    parser.add_argument("--skip-fence-fault", action="store_true",
                        help="negative test: skip rollback retry tombstones")
    parser.add_argument("--slow-recovery-fault", type=float, default=0.0,
                        help="negative test: add N seconds to rollback catch-up")
    parser.add_argument("--suppress-conflict-fault", action="store_true",
                        help="negative test: mark conflicts recorded anyway")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    result = run_scenario(ScenarioConfig(), _fault_from_args(args))
    report = validate(result)

    rollback = result.shard_a().get("n0").rollback_report
    print("== MongoDB replica rollback validation ==")
    if rollback is not None:
        print(
            f"rollback: common=({rollback.common_term},{rollback.common_optime}) "
            f"records={len(rollback.records)} explainable={rollback.explainable} "
            f"unexplainable={rollback.unexplainable} "
            f"window={rollback.duration:.2f}s"
        )
    print(
        f"throughput baseline={result.baseline.throughput():.2f}/s "
        f"post-heal={result.post_heal.throughput():.2f}/s | "
        f"P99 baseline={result.baseline.latency.p99():.3f}s "
        f"post-heal={result.post_heal.latency.p99():.3f}s"
    )
    for rule in report.results:
        marker = "PASS" if rule.passed else "FAIL"
        print(f"[{marker}] {rule.rule_id}: {rule.title} -- {rule.detail}")
    print(f"overall: {'PASS' if report.passed else 'FAIL'}")

    if args.json_path:
        payload = {
            "validation": report.as_dict(),
            "memory_peaks": result.memory.peaks(),
            "fault": asdict(result.fault),
        }
        with open(args.json_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
        print(f"JSON report written to {args.json_path}")
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
