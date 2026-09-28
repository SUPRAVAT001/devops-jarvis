"""
In-Memory Metrics Foundation for DevOps Jarvis.

Tracks task counters, execution latency, rollback frequency, policy decisions,
and approval states. Compatible with Prometheus exporter interfaces.
"""

from collections import defaultdict
from dataclasses import dataclass, field
import threading
import time


@dataclass
class MetricsCollector:
    """Thread-safe metric counters and latency observations."""

    _lock: threading.Lock = field(default_factory=threading.Lock)
    _counters: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    _latencies: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))

    def increment(self, metric: str, amount: int = 1) -> None:
        with self._lock:
            self._counters[metric] += amount

    def record_latency(self, metric: str, duration_seconds: float) -> None:
        with self._lock:
            self._latencies[metric].append(duration_seconds)

    def get_count(self, metric: str) -> int:
        with self._lock:
            return self._counters.get(metric, 0)

    def get_latencies(self, metric: str) -> list[float]:
        with self._lock:
            return list(self._latencies.get(metric, []))

    def get_summary(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counters)

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._latencies.clear()


# Global singleton instance for application metrics
global_metrics = MetricsCollector()
