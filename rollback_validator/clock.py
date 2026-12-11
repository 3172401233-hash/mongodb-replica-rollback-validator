"""Deterministic virtual clock and event scheduler.

All timing in the simulation is virtual, so recovery deadlines and latency
distributions are fully reproducible across runs.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class _Scheduled:
    due: float
    seq: int
    callback: Callable[[], None] = field(compare=False)


class VirtualClock:
    """Manual clock whose :meth:`advance` runs all due callbacks in order."""

    def __init__(self) -> None:
        self.now: float = 0.0
        self._queue: list[_Scheduled] = []
        self._seq = 0

    def schedule(self, delay: float, callback: Callable[[], None]) -> int:
        """Schedule ``callback`` after ``delay`` virtual seconds."""
        if delay < 0:
            raise ValueError("scheduled delay must be non-negative")
        self._seq += 1
        heapq.heappush(self._queue, _Scheduled(self.now + delay, self._seq, callback))
        return self._seq

    def advance(self, seconds: float) -> int:
        """Advance the clock, firing every event due within the interval."""
        deadline = self.now + seconds
        fired = 0
        while self._queue and self._queue[0].due <= deadline:
            event = heapq.heappop(self._queue)
            self.now = event.due
            event.callback()
            fired += 1
        self.now = deadline
        return fired

    def run_until(self, condition: Callable[[], bool], limit: float = 60.0) -> bool:
        """Keep firing events until ``condition`` holds or ``limit`` elapses."""
        deadline = self.now + limit
        while not condition():
            if not self._queue or self._queue[0].due > deadline:
                self.now = deadline if self._queue else self.now
                return condition()
            event = heapq.heappop(self._queue)
            self.now = event.due
            event.callback()
        return True

    def pending(self) -> int:
        return len(self._queue)
