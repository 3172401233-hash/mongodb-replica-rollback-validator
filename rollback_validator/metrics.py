"""Metrics collection: latency percentiles, throughput and bounded gauges."""

from __future__ import annotations

from dataclasses import dataclass, field


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    lower = int(rank)
    upper = min(lower + 1, len(sorted_values) - 1)
    fraction = rank - lower
    return sorted_values[lower] * (1 - fraction) + sorted_values[upper] * fraction


@dataclass
class LatencyRecorder:
    _values: list[float] = field(default_factory=list)

    def observe(self, latency: float) -> None:
        self._values.append(latency)

    def p99(self) -> float:
        return percentile(sorted(self._values), 99.0)

    def count(self) -> int:
        return len(self._values)

    def values(self) -> tuple[float, ...]:
        return tuple(self._values)


class BoundedGauge:
    """Tracks a size against a hard cap and remembers every violation."""

    def __init__(self, name: str, cap: int) -> None:
        self.name = name
        self.cap = cap
        self.peak = 0
        self.violations: list[tuple[float, int]] = []

    def sample(self, now: float, value: int) -> None:
        self.peak = max(self.peak, value)
        if value > self.cap:
            self.violations.append((now, value))

    def within_cap(self) -> bool:
        return not self.violations and self.peak <= self.cap


@dataclass
class PhaseMetrics:
    """Per-phase aggregates used for the 75% throughput and P99 SLOs."""

    name: str
    duration: float
    successes: int = 0
    failures: int = 0
    latency: LatencyRecorder = field(default_factory=LatencyRecorder)

    def record(self, latency: float, ok: bool) -> None:
        self.latency.observe(latency)
        if ok:
            self.successes += 1
        else:
            self.failures += 1

    def throughput(self) -> float:
        return self.successes / self.duration if self.duration else 0.0


class MemoryRegistry:
    """All hard-bounded resources register gauges here for the final report."""

    def __init__(self) -> None:
        self._gauges: dict[str, BoundedGauge] = {}

    def register(self, name: str, cap: int) -> BoundedGauge:
        gauge = BoundedGauge(name, cap)
        self._gauges[name] = gauge
        return gauge

    def sample_all(self, now: float, sizes: dict[str, int]) -> None:
        for name, gauge in self._gauges.items():
            gauge.sample(now, sizes.get(name, 0))

    def all_within_caps(self) -> bool:
        return all(gauge.within_cap() for gauge in self._gauges.values())

    def peaks(self) -> dict[str, int]:
        return {name: gauge.peak for name, gauge in self._gauges.items()}
