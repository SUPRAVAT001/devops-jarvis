"""
M7 Phase 1 — Progressive Rollout Policy Configuration & Deterministic Evaluation.

Defines governed rollout policy thresholds and deterministic evaluation rules:
- Dwell windows (Dev: 180s, Staging: 180s, Prod: 600s)
- Mathematical thresholds:
  * Error rate difference delta (default: 1.0 percentage point)
  * Latency p95 relative degradation (default: 25.0%)
  * Consecutive breach confirmation (default: 3 samples)
  * Instant abort on CrashLoopBackOff or severe surge (>= 5.0 pp)
- Epistemic invariants:
  * UNKNOWN != SAFE (unknown telemetry yields INCONCLUSIVE)
  * STALE != FRESH (stale telemetry yields INCONCLUSIVE)
  * Low samples yield PAUSE_COLLECT_MORE, never auto-advance
"""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from jarvis.domain.canary import (
    CanaryMetricDifferential,
    ObservationWindowConfig,
    StageDecision,
)


class RolloutPolicyConfig(BaseModel):
    """
    Governed policy configuration for canary stage progression and abort gates.

    Enforces deterministic thresholds without stochastic or black-box algorithms.
    """

    model_config = ConfigDict(frozen=True)

    policy_id: str = Field(default_factory=lambda: f"pol-{uuid4().hex[:8]}")
    tenant_id: str = Field(...)
    environment: str = Field(...)
    max_error_rate_delta_pp: float = Field(
        default=1.0,
        ge=0.0,
        description="Maximum permitted error rate difference in percentage points (e.g. 1.0 pp)",
    )
    max_latency_p95_relative_increase: float = Field(
        default=0.25,
        ge=0.0,
        description="Maximum permitted relative increase in p95 latency (e.g. 0.25 = 25%)",
    )
    max_consecutive_breaches_to_abort: int = Field(
        default=3,
        ge=1,
        description="Number of consecutive breached samples required to trigger performance abort",
    )
    severe_error_surge_threshold_pp: float = Field(
        default=5.0,
        ge=1.0,
        description="Immediate abort threshold for catastrophic error rate surge in percentage points",
    )
    dwell_seconds: int = Field(default=180, ge=10)
    min_samples_required: int = Field(default=10, ge=1)
    max_observation_seconds: int = Field(default=600, ge=30)
    freshness_threshold_seconds: int = Field(default=60, ge=5)
    require_human_approval_above_weight: float | None = Field(
        default=None,
        description="Traffic weight percentage above which human approval is mandatory (e.g. 50.0%)",
    )
    allow_replica_approximation: bool = Field(
        default=False,
        description="Whether this environment permits replica-ratio capacity approximation",
    )

    @classmethod
    def default_for_environment(cls, tenant_id: str, environment: str) -> RolloutPolicyConfig:
        """Create standard governed defaults tailored to the operational environment."""
        env_lower = environment.lower()
        if "test" in env_lower:
            return cls(
                tenant_id=tenant_id,
                environment=environment,
                max_error_rate_delta_pp=2.0,
                max_latency_p95_relative_increase=0.35,
                max_consecutive_breaches_to_abort=2,
                severe_error_surge_threshold_pp=5.0,
                dwell_seconds=12,  # 12 seconds test dwell
                min_samples_required=10,
                max_observation_seconds=120,
                freshness_threshold_seconds=60,
                require_human_approval_above_weight=None,
                allow_replica_approximation=True,
            )
        elif "prod" in env_lower:
            return cls(
                tenant_id=tenant_id,
                environment=environment,
                max_error_rate_delta_pp=1.0,
                max_latency_p95_relative_increase=0.25,
                max_consecutive_breaches_to_abort=3,
                severe_error_surge_threshold_pp=5.0,
                dwell_seconds=600,  # 10 minutes
                min_samples_required=30,
                max_observation_seconds=1800,  # 30 minutes
                freshness_threshold_seconds=60,
                require_human_approval_above_weight=50.0,
                allow_replica_approximation=False,  # Production strictly requires real routing
            )
        elif "stag" in env_lower:
            return cls(
                tenant_id=tenant_id,
                environment=environment,
                max_error_rate_delta_pp=1.0,
                max_latency_p95_relative_increase=0.25,
                max_consecutive_breaches_to_abort=3,
                severe_error_surge_threshold_pp=5.0,
                dwell_seconds=180,  # 3 minutes
                min_samples_required=10,
                max_observation_seconds=600,
                freshness_threshold_seconds=60,
                require_human_approval_above_weight=None,
                allow_replica_approximation=True,
            )
        else:  # development / test
            return cls(
                tenant_id=tenant_id,
                environment=environment,
                max_error_rate_delta_pp=2.0,
                max_latency_p95_relative_increase=0.35,
                max_consecutive_breaches_to_abort=2,
                severe_error_surge_threshold_pp=5.0,
                dwell_seconds=180,  # 3 minutes
                min_samples_required=10,
                max_observation_seconds=600,
                freshness_threshold_seconds=60,
                require_human_approval_above_weight=None,
                allow_replica_approximation=True,
            )

    def to_observation_config(self) -> ObservationWindowConfig:
        return ObservationWindowConfig(
            environment=self.environment,
            dwell_seconds=self.dwell_seconds,
            min_samples=self.min_samples_required,
            max_observation_seconds=self.max_observation_seconds,
            freshness_threshold_seconds=self.freshness_threshold_seconds,
        )

    def evaluate_differential(
        self,
        diff: CanaryMetricDifferential,
        current_consecutive_breaches: int = 0,
    ) -> tuple[StageDecision, str, int]:
        """
        Evaluate live comparative telemetry differential under deterministic policy rules.

        Returns:
            (StageDecision, reason_string, updated_consecutive_breaches)
        """
        # 1. Epistemic Guard: Missing, stale, or unknown telemetry
        if diff.is_unknown:
            return (
                StageDecision.INCONCLUSIVE,
                "Telemetry is unknown or incomplete; cannot verify safety.",
                current_consecutive_breaches,
            )
        if diff.is_stale:
            return (
                StageDecision.INCONCLUSIVE,
                "Telemetry is stale; metric age exceeds freshness threshold.",
                current_consecutive_breaches,
            )
        if not diff.is_comparable:
            return (
                StageDecision.INCONCLUSIVE,
                "Baseline and canary telemetry are not comparable.",
                current_consecutive_breaches,
            )

        # 2. Instant Severe Failure: Pod CrashLoop or OOM
        if diff.canary_crashloops > 0:
            return (
                StageDecision.ABORT_AND_RECOVER,
                f"Canary pod CrashLoopBackOff detected (count={diff.canary_crashloops}). Instant abort.",
                current_consecutive_breaches + 1,
            )
        if diff.canary_restarts > 0:
            return (
                StageDecision.ABORT_AND_RECOVER,
                f"Canary container restarts detected (count={diff.canary_restarts}). Instant abort.",
                current_consecutive_breaches + 1,
            )

        # 3. Severe Error Rate Surge
        if diff.error_rate_delta_pp is not None and diff.error_rate_delta_pp >= self.severe_error_surge_threshold_pp:
            return (
                StageDecision.ABORT_AND_RECOVER,
                f"Severe error rate surge detected (Δerr={diff.error_rate_delta_pp:+.2f}pp >= {self.severe_error_surge_threshold_pp}pp). Instant abort.",
                current_consecutive_breaches + 1,
            )

        # 4. Threshold Breach Check
        is_error_breach = (
            diff.error_rate_delta_pp is not None
            and diff.error_rate_delta_pp > self.max_error_rate_delta_pp
        )
        is_latency_breach = (
            diff.latency_p95_relative_increase is not None
            and diff.latency_p95_relative_increase > self.max_latency_p95_relative_increase
        )

        if is_error_breach or is_latency_breach:
            updated_breaches = current_consecutive_breaches + 1
            breach_reasons = []
            if is_error_breach:
                breach_reasons.append(f"Δerr={diff.error_rate_delta_pp:+.2f}pp > {self.max_error_rate_delta_pp}pp")
            if is_latency_breach:
                breach_reasons.append(
                    f"Δlat={diff.latency_p95_relative_increase*100:+.1f}% > {self.max_latency_p95_relative_increase*100:.1f}%"
                )
            reason_str = ", ".join(breach_reasons)

            if updated_breaches >= self.max_consecutive_breaches_to_abort:
                return (
                    StageDecision.ABORT_AND_RECOVER,
                    f"Sustained threshold breach confirmed ({updated_breaches}/{self.max_consecutive_breaches_to_abort} cycles): {reason_str}. Triggering governed recovery.",
                    updated_breaches,
                )
            else:
                return (
                    StageDecision.PAUSE_COLLECT_MORE,
                    f"Transient threshold breach detected ({updated_breaches}/{self.max_consecutive_breaches_to_abort} cycles): {reason_str}. Pausing observation.",
                    updated_breaches,
                )

        # Reset consecutive breaches on clean sample
        updated_breaches = 0

        # 5. Sample Sufficiency Check
        if not diff.is_sufficient or diff.sample_count < self.min_samples_required:
            return (
                StageDecision.PAUSE_COLLECT_MORE,
                f"Insufficient sample count ({diff.sample_count} < required {self.min_samples_required}). Collecting more evidence.",
                updated_breaches,
            )

        # 6. Clean Progression Eligibility
        return (
            StageDecision.SAFE_TO_PROGRESS,
            f"All stage criteria satisfied: Δerr={diff.error_rate_delta_pp:+.2f}pp, Δlat={diff.latency_p95_relative_increase*100:+.1f}%, samples={diff.sample_count}.",
            updated_breaches,
        )
