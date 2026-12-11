"""Deterministic network-partition and rollback end-to-end scenario."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .client import Client, Connection, Outcome
from .clock import VirtualClock
from .conflict import ConflictKind, ConflictLedger
from .member import RollbackReport
from .metrics import MemoryRegistry, PhaseMetrics
from .replicaset import Limits, ReplicaSet


@dataclass
class FaultInjection:
    """Switches used by negative tests; the default run injects nothing."""

    dual_primary_after_heal: bool = False
    allow_old_primary_appends: bool = False
    skip_fence_tombstones: bool = False
    slow_recovery_seconds: float = 0.0
    suppress_conflict_recording: bool = False


@dataclass
class ScenarioConfig:
    baseline_seconds: float = 4.0
    partition_seconds: float = 8.0
    post_heal_seconds: float = 6.0
    write_interval: float = 0.2
    oplog_cap: int = 10
    preimage_window: int = 4
    session_cap: int = 4096
    waiter_cap: int = 1024
    journal_cap: int = 512
    conflict_cap: int = 2048
    isolated_writes: int = 6
    majority_side_writes: int = 8


@dataclass
class ScenarioResult:
    clock: VirtualClock
    shards: dict[str, ReplicaSet]
    clients: dict[str, Client]
    baseline: PhaseMetrics
    post_heal: PhaseMetrics
    reports: list[RollbackReport]
    memory: MemoryRegistry
    gauges_by_resource: dict[str, list[str]]
    fault: FaultInjection
    outcomes: list[Outcome] = field(default_factory=list)

    def shard_a(self) -> ReplicaSet:
        return self.shards["shardA"]

    def shard_b(self) -> ReplicaSet:
        return self.shards["shardB"]


def _make_rs(
    name: str, clock: VirtualClock, cfg: ScenarioConfig, ledger: ConflictLedger
) -> ReplicaSet:
    limits = Limits(
        oplog_entries=cfg.oplog_cap,
        preimage_window=cfg.preimage_window,
        session_records=cfg.session_cap,
        wc_waiters=cfg.waiter_cap,
        journal_records=cfg.journal_cap,
        conflicts=cfg.conflict_cap,
    )
    rs = ReplicaSet.bootstrap(
        name, ["n0", "n1", "n2"], clock,
        limits=limits, ledger=ledger,
    )
    return rs


def run_scenario(
    cfg: ScenarioConfig | None = None,
    fault: FaultInjection | None = None,
) -> ScenarioResult:
    """Execute the full partition/heal scenario on two independent shards."""
    cfg = cfg or ScenarioConfig()
    fault = fault or FaultInjection()
    clock = VirtualClock()
    ledger = ConflictLedger(cfg.conflict_cap)

    shard_a = _make_rs("shardA", clock, cfg, ledger)
    shard_b = _make_rs("shardB", clock, cfg, ConflictLedger(cfg.conflict_cap))
    for rs in (shard_a, shard_b):
        rs.start_ticks()

    memory = MemoryRegistry()
    gauge_resources: dict[str, list[str]] = {}
    for rs in (shard_a, shard_b):
        for member in rs.members:
            prefix = f"{rs.name}.{member.name}"
            memory.register(f"{prefix}.oplog", cfg.oplog_cap)
            memory.register(f"{prefix}.preimages", cfg.preimage_window)
            memory.register(f"{prefix}.sessions", cfg.session_cap)
            memory.register(f"{prefix}.waiters", cfg.waiter_cap)
            memory.register(f"{prefix}.journal", cfg.journal_cap)
            gauge_resources.setdefault("oplog", []).append(f"{prefix}.oplog")
            gauge_resources.setdefault("preimages", []).append(f"{prefix}.preimages")
            gauge_resources.setdefault("sessions", []).append(f"{prefix}.sessions")
            gauge_resources.setdefault("waiters", []).append(f"{prefix}.waiters")
            gauge_resources.setdefault("journal", []).append(f"{prefix}.journal")
    memory.register("conflicts", cfg.conflict_cap)

    def sample_memory() -> None:
        sizes: dict[str, int] = {}
        for rs in (shard_a, shard_b):
            for member in rs.members:
                prefix = f"{rs.name}.{member.name}"
                sizes[f"{prefix}.oplog"] = len(member.oplog)
                sizes[f"{prefix}.preimages"] = len(member.oplog._preimages)
                sizes[f"{prefix}.sessions"] = len(member.sessions)
                sizes[f"{prefix}.waiters"] = len(member.waiters)
                sizes[f"{prefix}.journal"] = len(member.journal)
        sizes["conflicts"] = len(ledger) + len(shard_b.ledger)
        memory.sample_all(clock.now, sizes)

    baseline = PhaseMetrics("baseline", cfg.baseline_seconds)
    post_heal = PhaseMetrics("post_heal", cfg.post_heal_seconds)

    app = Client("app", shard_a, "partition-branch")
    healthy = Client("healthy", shard_a, "majority-branch")
    neighbor = Client("neighbor", shard_b, "neighbor-shard")

    app_conn = app.open_connection()
    healthy_conn = healthy.open_connection()
    neighbor_conn = neighbor.open_connection()

    # Phase 0: prime documents and establish the steady-state baseline.
    _prime_documents(shard_a, app, app_conn, clock)
    steady_client = Client("steady", shard_a, "baseline")
    steady_conn = steady_client.open_connection()
    _steady_workload(
        shard_a, steady_client, steady_conn, clock, cfg, memory,
        sample_memory, baseline,
    )
    _steady_workload(
        shard_b, neighbor, neighbor_conn, clock, cfg, memory,
        sample_memory, None,
    )

    # Phase 1: isolate the old primary n0; the majority elects n1.
    shard_a.partition_sides("n0")
    clock.advance(shard_a.timing.heartbeat * 2)
    old_primary = shard_a.get("n0")
    new_primary = shard_a.elect("n1")
    sample_memory()

    stale_conn = app_conn
    app.mark_stale(stale_conn)
    fresh_conn = healthy.rehandshake(healthy_conn)

    # Divergent branch: old primary keeps accepting local writes.
    divergent_outcomes = _isolated_branch_writes(
        old_primary, app, stale_conn, cfg, clock
    )
    # Majority branch: new primary serves the surviving side.
    _majority_side_writes(
        shard_a, new_primary, healthy, fresh_conn, cfg, clock
    )
    # Stale connection keeps issuing write-concern requests on old commit point.
    stale_outcome = app.write(
        stale_conn, "staleDoc", 1, session_id="sess-stale",
        txn_number=1, needed_acks=2,
    )
    # Let heartbeat ticks run while the partition persists: the stale
    # majority write-concern request can never gain a second ack and must
    # time out (later the fence force-fails any surviving waiters).
    clock.advance(shard_a.timing.wc_default_timeout + shard_a.timing.heartbeat)
    sample_memory()

    # Phase 2: heal the partition and run the bounded rollback sequence.
    if fault.allow_old_primary_appends:
        pass  # handled by the scheduled faulty append below
    if fault.skip_fence_tombstones:
        old_primary.install_fence_tombstones = lambda records, leader: None  # type: ignore
    if fault.slow_recovery_seconds:
        shard_a.timing.rollback_catchup += fault.slow_recovery_seconds
    if fault.suppress_conflict_recording:
        old_primary.suppress_conflicts = True

    reports: list[RollbackReport] = []
    shard_a.on_report = reports.append
    shard_a.heal()
    if fault.allow_old_primary_appends:
        # Simulate a broken fence: the old primary reopens for writes in its
        # stale term after the heal instead of staying in rollback/secondary.
        clock.schedule(
            shard_a.timing.rollback_analyze
            + shard_a.timing.rollback_truncate
            + 0.05,
            lambda: _faulty_old_primary_append(old_primary),
        )
    clock.advance(
        shard_a.timing.rollback_analyze
        + shard_a.timing.rollback_truncate
        + shard_a.timing.rollback_catchup
        + 0.05
    )
    sample_memory()

    if fault.dual_primary_after_heal:
        old_primary.state = type(old_primary.state).PRIMARY
        old_primary.fenced_term = None

    # Phase 3: client retries rolled-back writes against the new primary.
    retry_conn = app.rehandshake(stale_conn)
    retry_results: list[Outcome] = []
    for outcome in divergent_outcomes:
        retry_results.append(app.retry_write(retry_conn, outcome))
    # Stale-epoch connection must still be rejected before rehandshake.
    stale_epoch_outcome = app.write(
        Connection(app.client_id, "n1", epoch=1, term=1),
        "staleDoc", 2, needed_acks=1,
    )

    # Reconcile the two retained branches into explicit terminal states.
    unexplainable_keys = frozenset(
        conflict.retry_key
        for conflict in ledger.of_kind(ConflictKind.UNEXPLAINABLE_WRITE)
        if conflict.retry_key is not None
    )
    app.reconcile_rollback(shard_a.rolled_back_retry_keys(), unexplainable_keys)

    # Post-heal steady-state workload for SLO comparison.
    post_client = Client("post", shard_a, "post-heal")
    post_conn = post_client.open_connection()
    _post_heal_workload(
        shard_a, post_client, post_conn, clock, cfg, memory,
        sample_memory, post_heal,
    )
    _steady_workload(
        shard_b, neighbor, neighbor_conn, clock, cfg, memory,
        sample_memory, None,
    )
    sample_memory()

    all_outcomes = (
        app.outcomes + healthy.outcomes + steady_client.outcomes
        + post_client.outcomes + neighbor.outcomes
    )
    return ScenarioResult(
        clock=clock,
        shards={"shardA": shard_a, "shardB": shard_b},
        clients={"app": app, "healthy": healthy, "neighbor": neighbor},
        baseline=baseline,
        post_heal=post_heal,
        reports=reports,
        memory=memory,
        gauges_by_resource=gauge_resources,
        fault=fault,
        outcomes=all_outcomes,
    )


def _prime_documents(
    rs: ReplicaSet, client: Client, conn: Connection, clock: VirtualClock
) -> None:
    for index in range(1, 4):
        client.write(conn, f"doc{index}", index * 10)
        clock.advance(rs.timing.heartbeat)


def _faulty_old_primary_append(old_primary: "object") -> None:
    """Negative-test helper: bypass the fence and append in the stale term."""
    from .member import MemberState

    old_primary.fenced_term = None
    old_primary.state = MemberState.PRIMARY
    old_primary.term = 1
    optime = old_primary.allocate_optime()
    prev_hash = (
        old_primary.oplog.entries()[-1].entry_hash
        if old_primary.oplog.entries() else 0
    )
    from .oplog import OplogEntry

    entry = OplogEntry(
        term=1, optime=optime, author=old_primary.name,
        doc_id="fenceViolation", new_value=-1, old_value=None,
        session_id=None, txn_number=None,
        prev_hash=prev_hash,
        entry_hash=900000 + optime,
    )
    old_primary.oplog.append(entry)
    old_primary.docs.apply(entry)


def _steady_workload(
    rs: ReplicaSet,
    client: Client,
    conn: Connection,
    clock: VirtualClock,
    cfg: ScenarioConfig,
    memory: MemoryRegistry,
    sample_memory: "callable",
    phase: Optional[PhaseMetrics],
) -> None:
    iterations = int(cfg.baseline_seconds / cfg.write_interval)
    for index in range(iterations):
        start = clock.now
        client.write(conn, f"steady-{rs.name}", index, needed_acks=1)
        latency = clock.now - start + cfg.write_interval
        if phase is not None:
            phase.record(latency, True)
        clock.advance(cfg.write_interval)
        sample_memory()


def _isolated_branch_writes(
    old_primary: "object",
    client: Client,
    conn: Connection,
    cfg: ScenarioConfig,
    clock: VirtualClock,
) -> list[Outcome]:
    outcomes: list[Outcome] = []
    for index in range(1, cfg.isolated_writes + 1):
        # Reuse doc1 so capped-oplog preimage loss is exercised on rollback.
        doc_id = "doc1" if index <= 2 else f"branchDoc{index}"
        outcome = client.write(
            conn, doc_id, 100 + index,
            session_id=f"sess-old-{index}", txn_number=index,
            needed_acks=1,
        )
        outcomes.append(outcome)
        clock.advance(0.1)
    return outcomes


def _majority_side_writes(
    rs: ReplicaSet,
    new_primary: "object",
    client: Client,
    conn: Connection,
    cfg: ScenarioConfig,
    clock: VirtualClock,
) -> None:
    for index in range(1, cfg.majority_side_writes + 1):
        client.write(
            conn, f"newBranchDoc{index}", 200 + index,
            session_id=f"sess-new-{index}", txn_number=index,
            needed_acks=1,
        )
        clock.advance(rs.timing.heartbeat)


def _post_heal_workload(
    rs: ReplicaSet,
    client: Client,
    conn: Connection,
    clock: VirtualClock,
    cfg: ScenarioConfig,
    memory: MemoryRegistry,
    sample_memory: "callable",
    phase: PhaseMetrics,
) -> None:
    iterations = int(cfg.post_heal_seconds / cfg.write_interval)
    for index in range(iterations):
        start = clock.now
        client.write(conn, "post-heal-doc", index, needed_acks=1)
        latency = clock.now - start + cfg.write_interval
        phase.record(latency, True)
        clock.advance(cfg.write_interval)
        sample_memory()
