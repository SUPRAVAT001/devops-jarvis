"""
M4 Phase 1 — Control-Loop Service Level Objectives (SLOs) & Latency Tracker.

Measures actual operational latencies across all 10 stages of the autonomous
control loop using real UTC timestamps from database models and events.

Design Principles:
- All measurements derive from real timestamps (never fabricated)
- Clearly distinguishes SLO Targets (configured goals) from Observed Measurements
- Records breaches when observed latencies exceed targets
- Thread-safe sample recording for rolling percentile analysis
- Tenant-scoped queries where appropriate
- No sensitive data or credentials recorded in SLO metrics
"""

from __future__ import annotations

import logging
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

from jarvis.control_loop.config import DEFAULT_CONFIG, SLOConfig

logger = logging.getLogger("jarvis.control_loop.slo")


@dataclass(frozen=True)
class StageMeasurement:
    """Latency measurement for a single execution stage."""

    stage_name: str
    target_seconds: float
    observed_seconds: float
    breached: bool
    correlation_id: str | None = None
    measured_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class _RollingLatency:
    """Thread-safe rolling window of latency samples for percentiles."""

    _samples: list[float] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _max_samples: int = 500

    def record(self, seconds: float) -> None:
        with self._lock:
            self._samples.append(seconds)
            if len(self._samples) > self._max_samples:
                self._samples = self._samples[-self._max_samples:]

    def get_stats(self) -> dict[str, float]:
        with self._lock:
            if not self._samples:
                return {"count": 0, "avg": 0.0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
            sorted_s = sorted(self._samples)
            n = len(sorted_s)
            return {
                "count": n,
                "avg": round(sum(sorted_s) / n, 3),
                "p50": round(sorted_s[max(0, int(n * 0.50) - 1)], 3),
                "p95": round(sorted_s[max(0, int(n * 0.95) - 1)], 3),
                "p99": round(sorted_s[max(0, int(n * 0.99) - 1)], 3),
            }


class SLOTracker:
    """Tracks, evaluates, and aggregates control-loop SLOs.

    Measures all 10 stages specified in M4 Phase 1 Capability 11:
    1. event_ingestion_latency
    2. queue_wait_latency
    3. event_processing_latency
    4. incident_creation_latency
    5. rca_latency
    6. remediation_decision_latency
    7. approval_wait_latency
    8. execution_latency
    9. verification_latency
    10. e2e_recovery_latency
    """

    _instance: "SLOTracker | None" = None
    _init_lock = threading.Lock()

    def __new__(cls, config: SLOConfig | None = None) -> "SLOTracker":
        if cls._instance is None:
            with cls._init_lock:
                if cls._instance is None:
                    inst = super().__new__(cls)
                    inst._init(config or DEFAULT_CONFIG.slo)
                    cls._instance = inst
        return cls._instance

    def _init(self, config: SLOConfig) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._stage_samples: dict[str, _RollingLatency] = {
            "ingestion": _RollingLatency(),
            "queue_wait": _RollingLatency(),
            "event_processing": _RollingLatency(),
            "incident_creation": _RollingLatency(),
            "rca": _RollingLatency(),
            "remediation_decision": _RollingLatency(),
            "approval_wait": _RollingLatency(),
            "execution": _RollingLatency(),
            "verification": _RollingLatency(),
            "e2e_recovery": _RollingLatency(),
        }
        self._breaches_total: int = 0
        self._recent_breaches: list[StageMeasurement] = []
        self._max_recent_breaches: int = 100

    def record_stage_latency(
        self,
        stage: str,
        observed_seconds: float,
        *,
        correlation_id: str | None = None,
    ) -> StageMeasurement:
        """Record an observed latency for a stage and check against target."""
        target = self._get_target_for_stage(stage)
        breached = observed_seconds > target if target > 0 else False

        if stage in self._stage_samples:
            self._stage_samples[stage].record(observed_seconds)

        measurement = StageMeasurement(
            stage_name=stage,
            target_seconds=target,
            observed_seconds=round(observed_seconds, 4),
            breached=breached,
            correlation_id=correlation_id,
        )

        if breached:
            with self._lock:
                self._breaches_total += 1
                self._recent_breaches.append(measurement)
                if len(self._recent_breaches) > self._max_recent_breaches:
                    self._recent_breaches = self._recent_breaches[-self._max_recent_breaches:]
            logger.warning(
                "SLO breach on stage '%s': observed %.2fs > target %.2fs (correlation_id=%s)",
                stage,
                observed_seconds,
                target,
                correlation_id,
            )

        return measurement

    def _get_target_for_stage(self, stage: str) -> float:
        mapping = {
            "ingestion": self._config.ingestion_to_queue_slo_seconds,
            "queue_wait": self._config.queue_wait_slo_seconds,
            "event_processing": self._config.processing_slo_seconds,
            "incident_creation": self._config.ingestion_to_queue_slo_seconds,
            "rca": self._config.rca_slo_seconds,
            "remediation_decision": self._config.remediation_decision_slo_seconds,
            "approval_wait": 3600.0,  # default 1 hour human approval window
            "execution": self._config.execution_slo_seconds,
            "verification": self._config.verification_slo_seconds,
            "e2e_recovery": self._config.e2e_recovery_slo_seconds,
        }
        return mapping.get(stage, 60.0)

    def snapshot(self) -> dict[str, Any]:
        """Return a structured SLO status report contrasting targets vs observations."""
        with self._lock:
            breach_count = self._breaches_total
            recent = [asdict(b) for b in self._recent_breaches[-10:]]

        stages_report = {}
        for stage, tracker in self._stage_samples.items():
            target = self._get_target_for_stage(stage)
            stats = tracker.get_stats()
            stages_report[stage] = {
                "target_seconds": target,
                "observed_avg_seconds": stats["avg"],
                "observed_p50_seconds": stats["p50"],
                "observed_p95_seconds": stats["p95"],
                "observed_p99_seconds": stats["p99"],
                "sample_count": stats["count"],
                "status": "HEALTHY" if stats["p95"] <= target else "DEGRADED",
            }

        return {
            "overall_status": "HEALTHY" if breach_count == 0 else "BREACHES_RECORDED",
            "total_breaches": breach_count,
            "targets": {
                "ingestion_slo_seconds": self._config.ingestion_to_queue_slo_seconds,
                "queue_wait_slo_seconds": self._config.queue_wait_slo_seconds,
                "processing_slo_seconds": self._config.processing_slo_seconds,
                "rca_slo_seconds": self._config.rca_slo_seconds,
                "remediation_decision_slo_seconds": self._config.remediation_decision_slo_seconds,
                "execution_slo_seconds": self._config.execution_slo_seconds,
                "verification_slo_seconds": self._config.verification_slo_seconds,
                "e2e_recovery_slo_seconds": self._config.e2e_recovery_slo_seconds,
            },
            "stages": stages_report,
            "recent_breaches": recent,
        }

    @classmethod
    def reset_for_testing(cls) -> None:
        """Reset singleton for isolated test runs."""
        with cls._init_lock:
            if cls._instance is not None:
                cls._instance._init(DEFAULT_CONFIG.slo)


# Module-level singleton
slo_tracker = SLOTracker()
