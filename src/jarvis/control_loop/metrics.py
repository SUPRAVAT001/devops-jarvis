"""
M3 Phase 4 — Control Loop Worker Metrics.

Thread-safe, in-process counters for the SRE control loop worker.
These metrics are exposed via the /api/v1/control-loop/status endpoint.

Design:
- Pure Python counters (no Prometheus dependency for now)
- Thread-safe via atomic increments
- Labels are tenant-scoped where appropriate
- No sensitive payload data is ever recorded in metrics
"""

from __future__ import annotations

import threading
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class _Counter:
    """Thread-safe monotonic counter."""
    _value: int = field(default=0)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def increment(self, delta: int = 1) -> None:
        with self._lock:
            self._value += delta

    @property
    def value(self) -> int:
        return self._value


@dataclass
class _LatencyTracker:
    """Track processing latency in milliseconds (rolling window, thread-safe)."""
    _samples: list[float] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _max_samples: int = 1000

    def record(self, ms: float) -> None:
        with self._lock:
            self._samples.append(ms)
            if len(self._samples) > self._max_samples:
                self._samples = self._samples[-self._max_samples:]

    @property
    def avg_ms(self) -> float:
        with self._lock:
            if not self._samples:
                return 0.0
            return sum(self._samples) / len(self._samples)

    @property
    def p99_ms(self) -> float:
        with self._lock:
            if not self._samples:
                return 0.0
            sorted_s = sorted(self._samples)
            idx = max(0, int(len(sorted_s) * 0.99) - 1)
            return sorted_s[idx]


class ControlLoopMetrics:
    """
    Singleton metrics registry for the M3 Phase 4 control loop worker.

    Provides operational counters matching the spec:
    - events_received
    - events_processed
    - events_failed
    - events_retried
    - events_dead_lettered
    - processing_latency
    - active_workers
    - queue_depth
    - remediation_success
    - remediation_failure

    Security: No event payload data is ever stored in metrics.
    """

    _instance: "ControlLoopMetrics | None" = None
    _init_lock = threading.Lock()

    def __new__(cls) -> "ControlLoopMetrics":
        if cls._instance is None:
            with cls._init_lock:
                if cls._instance is None:
                    inst = super().__new__(cls)
                    inst._init()
                    cls._instance = inst
        return cls._instance

    def _init(self) -> None:
        self._events_received = _Counter()
        self._events_processed = _Counter()
        self._events_failed = _Counter()
        self._events_retried = _Counter()
        self._events_dead_lettered = _Counter()
        self._remediation_success = _Counter()
        self._remediation_failure = _Counter()
        self._latency = _LatencyTracker()
        self._active_workers: int = 0
        self._active_workers_lock = threading.Lock()
        self._started_at = datetime.now(timezone.utc)

        # Per-event-type counters (no tenant data in keys)
        self._per_type_processed: dict[str, int] = defaultdict(int)
        self._per_type_lock = threading.Lock()

    # --- Increment methods ---

    def record_received(self) -> None:
        self._events_received.increment()

    def record_processed(self, event_type: str, latency_ms: float) -> None:
        self._events_processed.increment()
        self._latency.record(latency_ms)
        with self._per_type_lock:
            self._per_type_processed[event_type] += 1

    def record_failed(self) -> None:
        self._events_failed.increment()

    def record_retried(self) -> None:
        self._events_retried.increment()

    def record_dead_lettered(self) -> None:
        self._events_dead_lettered.increment()

    def record_remediation_success(self) -> None:
        self._remediation_success.increment()

    def record_remediation_failure(self) -> None:
        self._remediation_failure.increment()

    def worker_started(self) -> None:
        with self._active_workers_lock:
            self._active_workers += 1

    def worker_stopped(self) -> None:
        with self._active_workers_lock:
            self._active_workers = max(0, self._active_workers - 1)

    # --- Snapshot ---

    def snapshot(self, *, queue_depth: dict[str, int] | None = None) -> dict[str, Any]:
        with self._per_type_lock:
            per_type = dict(self._per_type_processed)
        with self._active_workers_lock:
            active = self._active_workers

        return {
            "events_received": self._events_received.value,
            "events_processed": self._events_processed.value,
            "events_failed": self._events_failed.value,
            "events_retried": self._events_retried.value,
            "events_dead_lettered": self._events_dead_lettered.value,
            "remediation_success": self._remediation_success.value,
            "remediation_failure": self._remediation_failure.value,
            "processing_latency_avg_ms": round(self._latency.avg_ms, 2),
            "processing_latency_p99_ms": round(self._latency.p99_ms, 2),
            "active_workers": active,
            "queue_depth": queue_depth or {},
            "per_event_type": per_type,
            "uptime_seconds": int(
                (datetime.now(timezone.utc) - self._started_at).total_seconds()
            ),
        }

    @classmethod
    def reset_for_testing(cls) -> None:
        """Reset singleton state for isolated test runs."""
        with cls._init_lock:
            if cls._instance is not None:
                cls._instance._init()


# Module-level singleton
metrics = ControlLoopMetrics()
