"""Domain errors raised by the rollback validator simulation.

Every error maps to a distinct failure mode so the validator can assert that
unwanted states are rejected with explicit signals instead of silent drops.
"""


class ValidatorError(Exception):
    """Base class for all validator errors."""


class NotWritablePrimary(ValidatorError):
    """Target member cannot accept writes (secondary, rollback or removed)."""


class StaleEpoch(ValidatorError):
    """Connection uses an epoch that no longer matches the current primary."""


class StaleTermWrite(ValidatorError):
    """A fenced old primary refused to append an oplog entry for its term."""


class WriteConcernTimeout(ValidatorError):
    """Write concern wait expired or was force-failed on stepdown."""


class RetryConflict(ValidatorError):
    """Retry refers to a rolled-back write; the fence blocks re-commit."""


class UnexplainableWrite(ValidatorError):
    """Divergent oplog entry cannot be reconstructed after record reuse."""


class TableFull(ValidatorError):
    """A bounded in-memory table reached its hard cap."""


class NoCommonPoint(UnexplainableWrite):
    """Old oplog shares no retained common point with the new primary."""


class RollbackOverflow(UnexplainableWrite):
    """The bounded rollback journal cannot hold every rolled-back record."""


class FatalDivergence(ValidatorError):
    """Replica members diverged beyond repair; a manual resync is required."""
