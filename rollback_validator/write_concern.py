"""Bounded write-concern waiter registry."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .errors import TableFull, WriteConcernTimeout


@dataclass
class Waiter:
    request_id: str
    optime: int
    needed: int
    deadline: float
    on_success: Callable[[int], None]
    on_fail: Callable[[Exception], None]


class WriteConcernQueue:
    """Holds at most ``max_waiters`` pending acknowledgement requests."""

    def __init__(self, max_waiters: int) -> None:
        self.max_waiters = max_waiters
        self._waiters: dict[str, Waiter] = {}

    def add(self, waiter: Waiter) -> None:
        if waiter.request_id in self._waiters:
            raise ValueError(f"duplicate waiter {waiter.request_id}")
        if len(self._waiters) >= self.max_waiters:
            raise TableFull("write concern waiter queue is full")
        self._waiters[waiter.request_id] = waiter

    def remove(self, request_id: str) -> Waiter | None:
        return self._waiters.pop(request_id, None)

    def expire(self, now: float) -> list[Waiter]:
        expired = [w for w in self._waiters.values() if w.deadline <= now]
        for waiter in expired:
            del self._waiters[waiter.request_id]
            waiter.on_fail(WriteConcernTimeout("write concern deadline elapsed"))
        return expired

    def fail_all(self, error: Exception) -> list[Waiter]:
        waiters = list(self._waiters.values())
        self._waiters.clear()
        for waiter in waiters:
            waiter.on_fail(error)
        return waiters

    def satisfied(self, committed_optime: int) -> list[Waiter]:
        done = [
            w for w in self._waiters.values()
            if w.optime <= committed_optime
        ]
        for waiter in done:
            del self._waiters[waiter.request_id]
        return done

    def __len__(self) -> int:
        return len(self._waiters)
