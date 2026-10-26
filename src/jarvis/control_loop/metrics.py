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
    def p50_ms(self) -> float:
        with self._lock:
            if not self._samples:
                return 0.0
            sorted_s = sorted(self._samples)
            idx = max(0, int(len(sorted_s) * 0.50) - 1)
            return sorted_s[idx]

    @property
    def p95_ms(self) -> float:
        with self._lock:
            if not self._samples:
                return 0.0
            sorted_s = sorted(self._samples)
            idx = max(0, int(len(sorted_s) * 0.95) - 1)
            return sorted_s[idx]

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
    Singleton metrics registry for the M4 Phase 1 control loop worker.

    Provides operational counters matching the spec (Capability 12):
    - events_received_total
    - events_processed_total
    - events_failed_total
    - events_retried_total
    - events_dead_lettered_total
    - queue_depth
    - queue_oldest_age
    - processing_duration (avg)
    - processing_duration_p50
    - processing_duration_p95
    - processing_duration_p99
    - active_workers
    - stale_claims_recovered
    - database_failures
    - duplicate_executions_prevented
    - control_loop_success
    - control_loop_failure
    - recovery_duration

    Security: No credentials, secrets, raw prompts, or sensitive payloads
    are ever stored in metrics.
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
        self._stale_claims_recovered = _Counter()
        self._database_failures = _Counter()
        self._duplicate_executions_prevented = _Counter()
        self._latency = _LatencyTracker()
        self._recovery_latency = _LatencyTracker()
        self._active_workers: int = 0
        self._active_workers_lock = threading.Lock()
        self._started_at = datetime.now(timezone.utc)

        # M9 Phase 3 Reconciliation Metrics (Workstream F)
        self._reconciliation_runs = _Counter()
        self._reconciliation_candidates = _Counter()
        self._reconciliation_resumed = _Counter()
        self._reconciliation_already_completed = _Counter()
        self._reconciliation_deferred_active = _Counter()
        self._reconciliation_awaiting_approval = _Counter()
        self._reconciliation_retried = _Counter()
        self._reconciliation_intervention_required = _Counter()
        self._reconciliation_failures = _Counter()
        self._reconciliation_latency = _LatencyTracker()
        self._last_reconciliation_at: datetime | None = None
        self._reconciliation_lock = threading.Lock()

        # Enterprise Operational Readiness Metrics (M10.10)
        self._lease_conflicts = _Counter()
        self._stale_fencing_tokens = _Counter()
        self._unresolved_outcomes = _Counter()
        self._policy_denials = _Counter()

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

    def record_stale_recovered(self, count: int = 1) -> None:
        self._stale_claims_recovered.increment(count)

    def record_database_failure(self) -> None:
        self._database_failures.increment()

    def record_duplicate_prevented(self) -> None:
        self._duplicate_executions_prevented.increment()

    def record_recovery_duration(self, ms: float) -> None:
        self._recovery_latency.record(ms)

    def record_lease_conflict(self) -> None:
        self._lease_conflicts.increment()

    def record_stale_fencing_token(self) -> None:
        self._stale_fencing_tokens.increment()

    def record_unresolved_outcome(self) -> None:
        self._unresolved_outcomes.increment()

    def record_policy_denial(self) -> None:
        self._policy_denials.increment()

    def record_reconciliation(
        self,
        *,
        duration_ms: float,
        candidates: int = 0,
        resumed: int = 0,
        already_completed: int = 0,
        deferred_active: int = 0,
        awaiting_approval: int = 0,
        retried: int = 0,
        intervention_required: int = 0,
        failures: int = 0,
    ) -> None:
        """Record operational metrics for an M9 Phase 3 reconciliation run."""
        self._reconciliation_runs.increment()
        self._reconciliation_candidates.increment(candidates)
        self._reconciliation_resumed.increment(resumed)
        self._reconciliation_already_completed.increment(already_completed)
        self._reconciliation_deferred_active.increment(deferred_active)
        self._reconciliation_awaiting_approval.increment(awaiting_approval)
        self._reconciliation_retried.increment(retried)
        self._reconciliation_intervention_required.increment(intervention_required)
        self._reconciliation_failures.increment(failures)
        self._reconciliation_latency.record(duration_ms)
        with self._reconciliation_lock:
            self._last_reconciliation_at = datetime.now(timezone.utc)

    def worker_started(self) -> None:
        with self._active_workers_lock:
            self._active_workers += 1

    def worker_stopped(self) -> None:
        with self._active_workers_lock:
            self._active_workers = max(0, self._active_workers - 1)

    # --- Snapshot ---

    def snapshot(
        self,
        *,
        queue_depth: dict[str, int] | None = None,
        queue_oldest_age_seconds: float = 0.0,
    ) -> dict[str, Any]:
        with self._per_type_lock:
            per_type = dict(self._per_type_processed)
        with self._active_workers_lock:
            active = self._active_workers
        with self._reconciliation_lock:
            last_rec = (
                self._last_reconciliation_at.isoformat()
                if self._last_reconciliation_at
                else None
            )

        avg_lat = round(self._latency.avg_ms, 2)
        p50_lat = round(self._latency.p50_ms, 2)
        p95_lat = round(self._latency.p95_ms, 2)
        p99_lat = round(self._latency.p99_ms, 2)
        rec_avg = round(self._recovery_latency.avg_ms, 2)
        recon_avg = round(self._reconciliation_latency.avg_ms, 2)

        return {
            # Standard legacy keys for backward compatibility
            "events_received": self._events_received.value,
            "events_processed": self._events_processed.value,
            "events_failed": self._events_failed.value,
            "events_retried": self._events_retried.value,
            "events_dead_lettered": self._events_dead_lettered.value,
            "remediation_success": self._remediation_success.value,
            "remediation_failure": self._remediation_failure.value,
            "processing_latency_avg_ms": avg_lat,
            "processing_latency_p99_ms": p99_lat,

            # M4 Canonical spec keys
            "events_received_total": self._events_received.value,
            "events_processed_total": self._events_processed.value,
            "events_failed_total": self._events_failed.value,
            "events_retried_total": self._events_retried.value,
            "events_dead_lettered_total": self._events_dead_lettered.value,
            "control_loop_success": self._remediation_success.value,
            "control_loop_failure": self._remediation_failure.value,
            "processing_duration": avg_lat,
            "processing_duration_p50": p50_lat,
            "processing_duration_p95": p95_lat,
            "processing_duration_p99": p99_lat,
            "stale_claims_recovered": self._stale_claims_recovered.value,
            "database_failures": self._database_failures.value,
            "duplicate_executions_prevented": self._duplicate_executions_prevented.value,
            "recovery_duration": rec_avg,
            "queue_oldest_age": round(queue_oldest_age_seconds, 2),

            # M9 Phase 3 Reconciliation stats (Workstream F)
            "reconciliation_runs": self._reconciliation_runs.value,
            "reconciliation_candidates": self._reconciliation_candidates.value,
            "reconciliation_resumed": self._reconciliation_resumed.value,
            "reconciliation_already_completed": self._reconciliation_already_completed.value,
            "reconciliation_deferred_active": self._reconciliation_deferred_active.value,
            "reconciliation_awaiting_approval": self._reconciliation_awaiting_approval.value,
            "reconciliation_retried": self._reconciliation_retried.value,
            "reconciliation_intervention_required": self._reconciliation_intervention_required.value,
            "reconciliation_failures": self._reconciliation_failures.value,
            "reconciliation_duration_avg_ms": recon_avg,
            "last_reconciliation_at": last_rec,

            # Enterprise Operational Readiness (M10.10)
            "lease_conflicts_total": self._lease_conflicts.value,
            "stale_fencing_tokens_total": self._stale_fencing_tokens.value,
            "unresolved_outcomes_total": self._unresolved_outcomes.value,
            "policy_denials_total": self._policy_denials.value,

            # Shared context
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
