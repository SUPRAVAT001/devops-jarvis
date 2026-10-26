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
    max_latency_p99_relative_increase: float = Field(
        default=0.35,
        ge=0.0,
        description="Maximum permitted relative increase in p99 latency (e.g. 0.35 = 35%)",
    )
    severe_p99_latency_relative_increase: float = Field(
        default=1.0,
        ge=0.0,
        description="Immediate abort threshold for severe p99 latency surge (e.g. 1.0 = 100% / 2x baseline)",
    )
    max_cpu_saturation_pct: float | None = Field(
        default=85.0,
        ge=0.0,
        le=100.0,
        description="Maximum permitted canary CPU utilisation % before saturation breach",
    )
    max_memory_saturation_pct: float | None = Field(
        default=85.0,
        ge=0.0,
        le=100.0,
        description="Maximum permitted canary Memory utilisation % before saturation breach",
    )
    max_error_budget_consumption_pct: float | None = Field(
        default=100.0,
        ge=0.0,
        description="Maximum permitted error budget consumption percentage",
    )
    slo_target_error_rate_pct: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Configured SLO target error rate ceiling for canary",
    )
    slo_target_p95_latency_ms: float | None = Field(
        default=None,
        ge=0.0,
        description="Configured SLO target p95 latency ceiling for canary",
    )
    slo_target_p99_latency_ms: float | None = Field(
        default=None,
        ge=0.0,
        description="Configured SLO target p99 latency ceiling for canary",
    )
    required_slis: list[str] = Field(
        default_factory=lambda: ["error_rate", "p95_latency"],
        description="List of required SLIs that must have valid metrics to progress",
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
                max_latency_p99_relative_increase=0.40,
                severe_p99_latency_relative_increase=1.0,
                max_cpu_saturation_pct=85.0,
                max_memory_saturation_pct=85.0,
                max_error_budget_consumption_pct=100.0,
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
                max_latency_p99_relative_increase=0.35,
                severe_p99_latency_relative_increase=0.80,
                max_cpu_saturation_pct=80.0,
                max_memory_saturation_pct=80.0,
                max_error_budget_consumption_pct=100.0,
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
                max_latency_p99_relative_increase=0.35,
                severe_p99_latency_relative_increase=1.0,
                max_cpu_saturation_pct=85.0,
                max_memory_saturation_pct=85.0,
                max_error_budget_consumption_pct=100.0,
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
                max_latency_p99_relative_increase=0.40,
                severe_p99_latency_relative_increase=1.0,
                max_cpu_saturation_pct=85.0,
                max_memory_saturation_pct=85.0,
                max_error_budget_consumption_pct=100.0,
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

        # Check required SLIs presence
        if "p99_latency" in self.required_slis and diff.latency_p99_relative_increase is None:
            return (
                StageDecision.INCONCLUSIVE,
                "Required SLI p99_latency is missing from telemetry differential.",
                current_consecutive_breaches,
            )
        if "cpu_saturation" in self.required_slis and diff.canary_cpu_utilisation_pct is None:
            return (
                StageDecision.INCONCLUSIVE,
                "Required SLI cpu_saturation is missing from telemetry differential.",
                current_consecutive_breaches,
            )
        if "memory_saturation" in self.required_slis and diff.canary_memory_utilisation_pct is None:
            return (
                StageDecision.INCONCLUSIVE,
                "Required SLI memory_saturation is missing from telemetry differential.",
                current_consecutive_breaches,
            )
        if "error_budget" in self.required_slis and diff.error_budget_consumed_pct is None and self.slo_target_error_rate_pct is None:
            return (
                StageDecision.INCONCLUSIVE,
                "Required SLI error_budget is missing from telemetry differential.",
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

        # 3. Severe Error Rate Surge (Instant Abort)
        if diff.error_rate_delta_pp is not None and diff.error_rate_delta_pp >= self.severe_error_surge_threshold_pp:
            return (
                StageDecision.ABORT_AND_RECOVER,
                f"Severe error rate surge detected (Δerr={diff.error_rate_delta_pp:+.2f}pp >= {self.severe_error_surge_threshold_pp}pp). Instant abort.",
                current_consecutive_breaches + 1,
            )

        # 3b. Severe P99 Latency Surge (Instant Abort)
        if (
            diff.latency_p99_relative_increase is not None
            and diff.latency_p99_relative_increase >= self.severe_p99_latency_relative_increase
        ):
            return (
                StageDecision.ABORT_AND_RECOVER,
                (
                    f"Severe p99 latency surge detected (Δp99={diff.latency_p99_relative_increase*100:+.1f}% "
                    f">= {self.severe_p99_latency_relative_increase*100:.1f}%). Instant abort."
                ),
                current_consecutive_breaches + 1,
            )

        # 4. Multi-Metric Threshold Breach Check
        breach_reasons: list[str] = []

        # Error rate breach
        if diff.error_rate_delta_pp is not None and diff.error_rate_delta_pp > self.max_error_rate_delta_pp:
            breach_reasons.append(f"Δerr={diff.error_rate_delta_pp:+.2f}pp > {self.max_error_rate_delta_pp}pp")
        if (
            self.slo_target_error_rate_pct is not None
            and diff.canary_error_rate is not None
            and diff.canary_error_rate > self.slo_target_error_rate_pct
        ):
            breach_reasons.append(f"err_rate={diff.canary_error_rate:.2f}% > SLO {self.slo_target_error_rate_pct:.2f}%")

        # P95 latency breach
        if (
            diff.latency_p95_relative_increase is not None
            and diff.latency_p95_relative_increase > self.max_latency_p95_relative_increase
        ):
            breach_reasons.append(
                f"Δp95={diff.latency_p95_relative_increase*100:+.1f}% > {self.max_latency_p95_relative_increase*100:.1f}%"
            )
        if (
            self.slo_target_p95_latency_ms is not None
            and diff.canary_p95_latency is not None
            and diff.canary_p95_latency > self.slo_target_p95_latency_ms
        ):
            breach_reasons.append(f"p95={diff.canary_p95_latency:.1f}ms > SLO {self.slo_target_p95_latency_ms:.1f}ms")

        # P99 latency breach
        if (
            diff.latency_p99_relative_increase is not None
            and diff.latency_p99_relative_increase > self.max_latency_p99_relative_increase
        ):
            breach_reasons.append(
                f"Δp99={diff.latency_p99_relative_increase*100:+.1f}% > {self.max_latency_p99_relative_increase*100:.1f}%"
            )
        if (
            self.slo_target_p99_latency_ms is not None
            and diff.canary_p99_latency is not None
            and diff.canary_p99_latency > self.slo_target_p99_latency_ms
        ):
            breach_reasons.append(f"p99={diff.canary_p99_latency:.1f}ms > SLO {self.slo_target_p99_latency_ms:.1f}ms")

        # CPU saturation breach
        if (
            self.max_cpu_saturation_pct is not None
            and diff.canary_cpu_utilisation_pct is not None
            and diff.canary_cpu_utilisation_pct > self.max_cpu_saturation_pct
        ):
            breach_reasons.append(
                f"cpu={diff.canary_cpu_utilisation_pct:.1f}% > saturation ceiling {self.max_cpu_saturation_pct:.1f}%"
            )

        # Memory saturation breach
        if (
            self.max_memory_saturation_pct is not None
            and diff.canary_memory_utilisation_pct is not None
            and diff.canary_memory_utilisation_pct > self.max_memory_saturation_pct
        ):
            breach_reasons.append(
                f"mem={diff.canary_memory_utilisation_pct:.1f}% > saturation ceiling {self.max_memory_saturation_pct:.1f}%"
            )

        # Error budget consumption breach
        budget_consumed = diff.error_budget_consumed_pct
        if budget_consumed is None and self.slo_target_error_rate_pct is not None and self.slo_target_error_rate_pct > 0:
            if diff.canary_error_rate is not None:
                budget_consumed = (diff.canary_error_rate / self.slo_target_error_rate_pct) * 100.0

        if (
            self.max_error_budget_consumption_pct is not None
            and budget_consumed is not None
            and budget_consumed > self.max_error_budget_consumption_pct
        ):
            breach_reasons.append(
                f"budget_consumed={budget_consumed:.1f}% > budget ceiling {self.max_error_budget_consumption_pct:.1f}%"
            )

        if breach_reasons:
            updated_breaches = current_consecutive_breaches + 1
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
        p99_str = f", Δp99={diff.latency_p99_relative_increase*100:+.1f}%" if diff.latency_p99_relative_increase is not None else ""
        return (
            StageDecision.SAFE_TO_PROGRESS,
            f"All stage criteria satisfied: Δerr={diff.error_rate_delta_pp:+.2f}pp, Δlat={diff.latency_p95_relative_increase*100:+.1f}%{p99_str}, samples={diff.sample_count}.",
            updated_breaches,
        )
