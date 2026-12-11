"""MongoDB replica-set rollback validator.

A deterministic discrete-event simulator that recreates a network partition
with divergent primary branches and validates every rollback invariant and
resource/SLO requirement from the task statement.
"""

from .clock import VirtualClock
from .client import Client, OutcomeState
from .conflict import ConflictKind, ConflictLedger
from .errors import (
    NotWritablePrimary,
    RetryConflict,
    StaleEpoch,
    StaleTermWrite,
    UnexplainableWrite,
    WriteConcernTimeout,
)
from .member import MemberState, RollbackReport
from .oplog import OplogEntry, RetryKey, RollbackRecord
from .scenario import FaultInjection, ScenarioConfig, run_scenario
from .validator import ValidationReport, validate

__all__ = [
    "VirtualClock",
    "Client",
    "OutcomeState",
    "ConflictKind",
    "ConflictLedger",
    "NotWritablePrimary",
    "RetryConflict",
    "StaleEpoch",
    "StaleTermWrite",
    "UnexplainableWrite",
    "WriteConcernTimeout",
    "MemberState",
    "RollbackReport",
    "OplogEntry",
    "RetryKey",
    "RollbackRecord",
    "FaultInjection",
    "ScenarioConfig",
    "run_scenario",
    "ValidationReport",
    "validate",
]
