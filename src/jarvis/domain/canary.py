"""
M7 Phase 1 — Governed Progressive Delivery & Canary Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- RolloutStage: Ordered progression stages (10%, 25%, 50%, 100%)
- RolloutState: 18 deterministic, reconciled rollout lifecycle states
- RoutingCapability: REAL_WEIGHTED_TRAFFIC_SPLITTING, REPLICA_RATIO_APPROXIMATION, UNSUPPORTED
- RoutingVerificationStatus: UNVERIFIED, VERIFIED, DRIFT_DETECTED, FAILED
- StageDecision: Deterministic stage evaluation outcomes
- ObservationWindowConfig: Dwell windows and minimum sample thresholds
- CanaryMetricDifferential: Mathematical comparison between baseline and canary telemetry
- RolloutStageEvaluation: Evaluation audit record for a stage
- RolloutStateTransition: Immutable state transition history
- CanaryRollout: Aggregate root representing a progressive rollout

CRITICAL ARCHITECTURAL RULES:
1. GOVERNED ACTUATOR BOUNDARY: ExecutionController remains the sole actuator.
   Canary domain models do NOT execute infrastructure mutations directly.
2. REPLICA RATIOS ARE NOT GUARANTEED SPLITS: Replica-ratio weighting is strictly
   a capacity approximation and must never be reported as exact traffic percentages.
3. REQUESTED != VERIFIED: A requested routing weight is never assumed to be active
   until independently verified on the data plane.
4. EPISTEMIC GUARDS: UNKNOWN != SAFE, STALE != FRESH. Timer expiration alone
   never authorizes progression.
5. STRICT MULTI-TENANCY: All models mandate tenant_id. Cross-tenant access is prohibited.
6. NO CREDENTIALS: All secrets, tokens, and sensitive keys are scrubbed before serialization.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


# ---------------------------------------------------------------------------
# Mandatory Advisory Disclaimer
# ---------------------------------------------------------------------------

M7_ADVISORY_DISCLAIMER: str = (
    "GOVERNED PROGRESSIVE DELIVERY: Canary rollout state models and evaluation contracts "
    "govern progressive workload deployment. All infrastructure mutations must execute "
    "exclusively through the governed ExecutionController. Progressive delivery cannot "
    "bypass policy, simulation, or human authorization gates."
)

FORBIDDEN_KEY_FRAGMENTS = (
    "password",
    "secret",
    "token",
    "private_key",
    "kubeconfig",
    "credential",
    "api_key",
    "authorization",
    "bearer",
)


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------


def ensure_utc(dt: datetime | str | None) -> datetime | None:
    if dt is None:
        return None
    if isinstance(dt, str):
        try:
            iso_str = dt.replace("Z", "+00:00")
            dt = datetime.fromisoformat(iso_str)
        except Exception:
            return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def scrub_credentials(val: Any) -> Any:
    """Recursively scrub sensitive keys and credential materials from data."""
    if isinstance(val, dict):
        clean = {}
        for k, v in val.items():
            if any(frag in str(k).lower() for frag in FORBIDDEN_KEY_FRAGMENTS):
                clean[k] = "[REDACTED]"
            else:
                clean[k] = scrub_credentials(v)
        return clean
    elif isinstance(val, list):
        return [scrub_credentials(item) for item in val]
    return val


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class RolloutStage(StrEnum):
    """Ordered rollout progression stages."""

    STAGE_1_CANARY_10 = "10%"
    STAGE_2_CANARY_25 = "25%"
    STAGE_3_CANARY_50 = "50%"
    STAGE_4_FULL_PROMOTION = "100%"

    @property
    def target_weight(self) -> float:
        """Return the target percentage as a floating point number."""
        match self:
            case RolloutStage.STAGE_1_CANARY_10:
                return 10.0
            case RolloutStage.STAGE_2_CANARY_25:
                return 25.0
            case RolloutStage.STAGE_3_CANARY_50:
                return 50.0
            case RolloutStage.STAGE_4_FULL_PROMOTION:
                return 100.0

    @property
    def stage_number(self) -> int:
        match self:
            case RolloutStage.STAGE_1_CANARY_10:
                return 1
            case RolloutStage.STAGE_2_CANARY_25:
                return 2
            case RolloutStage.STAGE_3_CANARY_50:
                return 3
            case RolloutStage.STAGE_4_FULL_PROMOTION:
                return 4

    def next_stage(self) -> RolloutStage | None:
        """Return the next stage in the sequence, or None if at full promotion."""
        match self:
            case RolloutStage.STAGE_1_CANARY_10:
                return RolloutStage.STAGE_2_CANARY_25
            case RolloutStage.STAGE_2_CANARY_25:
                return RolloutStage.STAGE_3_CANARY_50
            case RolloutStage.STAGE_3_CANARY_50:
                return RolloutStage.STAGE_4_FULL_PROMOTION
            case RolloutStage.STAGE_4_FULL_PROMOTION:
                return None


class RolloutState(StrEnum):
    """
    The 18 reconciled, deterministic rollout lifecycle states.

    Categorized into 7 operational phases:
    1. Initial: CREATED
    2. Pre-Deployment: PREFLIGHT_VALIDATING, AWAITING_APPROVAL
    3. Infrastructure & Routing: CANARY_DEPLOYING, ROUTING_CONFIGURING, ROUTING_VERIFYING
    4. Observation & Evaluation: STAGE_OBSERVING, STAGE_EVALUATING, PAUSED_COLLECTING, AWAITING_SUPERVISION
    5. Progression & Promotion: ELIGIBLE_PROGRESSION, PROMOTING
    6. Abort & Governed Recovery: ABORT_INITIATED, RECOVERING
    7. Terminal Outcomes: COMPLETED, ABORTED, FAILED_PREFLIGHT, FAILED_INTERVENTION_REQUIRED
    """

    CREATED = "CREATED"
    PREFLIGHT_VALIDATING = "PREFLIGHT_VALIDATING"
    FAILED_PREFLIGHT = "FAILED_PREFLIGHT"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    CANARY_DEPLOYING = "CANARY_DEPLOYING"
    ROUTING_CONFIGURING = "ROUTING_CONFIGURING"
    ROUTING_VERIFYING = "ROUTING_VERIFYING"
    STAGE_OBSERVING = "STAGE_OBSERVING"
    STAGE_EVALUATING = "STAGE_EVALUATING"
    PAUSED_COLLECTING = "PAUSED_COLLECTING"
    AWAITING_SUPERVISION = "AWAITING_SUPERVISION"
    ELIGIBLE_PROGRESSION = "ELIGIBLE_PROGRESSION"
    PROMOTING = "PROMOTING"
    ABORT_INITIATED = "ABORT_INITIATED"
    RECOVERING = "RECOVERING"
    COMPLETED = "COMPLETED"
    ABORTED = "ABORTED"
    FAILED_INTERVENTION_REQUIRED = "FAILED_INTERVENTION_REQUIRED"

    @property
    def is_terminal(self) -> bool:
        """Return True if this is a final terminal state with no outbound transitions."""
        return self in (
            RolloutState.COMPLETED,
            RolloutState.ABORTED,
            RolloutState.FAILED_PREFLIGHT,
            RolloutState.FAILED_INTERVENTION_REQUIRED,
        )

    @property
    def is_active(self) -> bool:
        """Return True if the rollout is actively running and consuming cluster resources."""
        return not self.is_terminal and self != RolloutState.CREATED


class RoutingCapability(StrEnum):
    """Classification of traffic-routing capability supported by target environment."""

    REAL_WEIGHTED_TRAFFIC_SPLITTING = "real_weighted_traffic_splitting"
    REPLICA_RATIO_APPROXIMATION = "replica_ratio_approximation"
    UNSUPPORTED = "unsupported"


class RoutingVerificationStatus(StrEnum):
    """Verification state of the requested traffic routing configuration."""

    UNVERIFIED = "unverified"
    VERIFIED = "verified"
    DRIFT_DETECTED = "drift_detected"
    FAILED = "failed"


class StageDecision(StrEnum):
    """Deterministic stage evaluation outcome."""

    SAFE_TO_PROGRESS = "safe_to_progress"
    PAUSE_COLLECT_MORE = "pause_collect_more"
    REQUIRE_SUPERVISION = "require_supervision"
    ABORT_AND_RECOVER = "abort_and_recover"
    INCONCLUSIVE = "inconclusive"


class SLIMetricStatus(StrEnum):
    """Evaluation status for a single Service Level Indicator."""

    HEALTHY = "healthy"
    VIOLATION = "violation"
    MISSING = "missing"
    STALE = "stale"
    INVALID = "invalid"
    QUERY_FAILURE = "query_failure"
    INSUFFICIENT_SAMPLES = "insufficient_samples"
    INSUFFICIENT_DURATION = "insufficient_duration"


class SLIEvaluation(BaseModel):
    """Detailed evaluation result for a single SLI."""

    model_config = ConfigDict(frozen=True)

    metric_name: str = Field(..., description="SLI name: error_rate, p95_latency, p99_latency, cpu_saturation, memory_saturation, error_budget")
    status: SLIMetricStatus = Field(..., description="Evaluation outcome for this metric")
    baseline_value: float | None = Field(default=None)
    canary_value: float | None = Field(default=None)
    delta_or_ratio: float | None = Field(default=None, description="Difference or relative ratio")
    threshold: float | None = Field(default=None, description="Configured policy threshold")
    unit: str = Field(default="", description="Unit of measurement (e.g. pp, %, ms, ratio)")
    message: str = Field(default="", description="Human-readable assessment detail")


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class RolloutDomainError(Exception):
    """Base exception for progressive delivery domain violations."""
    pass


class IllegalRolloutTransitionError(RolloutDomainError):
    """Raised when an illegal state transition is attempted."""
    pass


# Backward-compatible alias
RolloutIllegalTransitionError = IllegalRolloutTransitionError


class ConflictingIdempotencyKeyError(RolloutDomainError):
    """Raised when an idempotency key is reused with conflicting transition parameters."""
    pass


class RolloutNotFoundError(RolloutDomainError):
    """Raised when a requested rollout does not exist for the authenticated tenant."""
    pass


class RolloutPreconditionError(RolloutDomainError):
    """Raised when a required precondition (dwell, samples, verification) is not met."""
    pass


# ---------------------------------------------------------------------------
# Domain Models
# ---------------------------------------------------------------------------


class ObservationWindowConfig(BaseModel):
    """Configuration for stage observation dwell windows and sampling requirements."""

    model_config = ConfigDict(frozen=True)

    environment: str = Field(..., description="Target environment (development, staging, production)")
    dwell_seconds: int = Field(..., ge=10, description="Minimum dwell observation period in seconds")
    min_samples: int = Field(..., ge=1, description="Minimum valid telemetry samples required for progression")
    max_observation_seconds: int = Field(..., ge=30, description="Maximum observation window before timeout")
    freshness_threshold_seconds: int = Field(default=60, ge=5, description="Maximum age of metrics to qualify as fresh")

    @classmethod
    def default_for_environment(cls, environment: str) -> ObservationWindowConfig:
        """Construct standard governed defaults based on environment."""
        env_lower = environment.lower()
        if "test" in env_lower:
            return cls(
                environment=environment,
                dwell_seconds=12,  # 12 seconds test dwell
                min_samples=10,
                max_observation_seconds=120,
                freshness_threshold_seconds=60,
            )
        elif "prod" in env_lower:
            return cls(
                environment=environment,
                dwell_seconds=600,  # 10 minutes
                min_samples=30,
                max_observation_seconds=1800,  # 30 minutes
                freshness_threshold_seconds=60,
            )
        elif "stag" in env_lower:
            return cls(
                environment=environment,
                dwell_seconds=180,  # 3 minutes
                min_samples=10,
                max_observation_seconds=600,
                freshness_threshold_seconds=60,
            )
        else:
            return cls(
                environment=environment,
                dwell_seconds=180,  # 3 minutes
                min_samples=10,
                max_observation_seconds=600,
                freshness_threshold_seconds=60,
            )


class CanaryMetricDifferential(BaseModel):
    """
    Mathematical comparison between baseline stable and canary telemetry.

    Explicitly differentiates percentage points (error rate) from
    relative percentage change (latency) and resource saturation.
    """

    model_config = ConfigDict(frozen=True)

    error_rate_delta_pp: float | None = Field(
        None,
        description="Arithmetic difference in error rate: Err_canary - Err_baseline (percentage points)",
    )
    latency_p95_relative_increase: float | None = Field(
        None,
        description="Relative latency change: (p95_canary - p95_baseline) / p95_baseline (ratio, e.g. 0.25 = 25%)",
    )
    latency_p99_relative_increase: float | None = Field(
        None,
        description="Relative p99 latency change: (p99_canary - p99_baseline) / p99_baseline (ratio, e.g. 0.35 = 35%)",
    )
    baseline_error_rate: float | None = Field(None, ge=0.0, le=100.0)
    canary_error_rate: float | None = Field(None, ge=0.0, le=100.0)
    baseline_p95_latency: float | None = Field(None, ge=0.0)
    canary_p95_latency: float | None = Field(None, ge=0.0)
    baseline_p99_latency: float | None = Field(None, ge=0.0)
    canary_p99_latency: float | None = Field(None, ge=0.0)
    baseline_cpu_utilisation_pct: float | None = Field(None, ge=0.0, le=100.0)
    canary_cpu_utilisation_pct: float | None = Field(None, ge=0.0, le=100.0)
    baseline_memory_utilisation_pct: float | None = Field(None, ge=0.0, le=100.0)
    canary_memory_utilisation_pct: float | None = Field(None, ge=0.0, le=100.0)
    error_budget_consumed_pct: float | None = Field(None, ge=0.0)
    sli_evaluations: dict[str, SLIEvaluation] = Field(default_factory=dict)
    canary_crashloops: int = Field(default=0, ge=0)
    canary_restarts: int = Field(default=0, ge=0)
    sample_count: int = Field(default=0, ge=0)
    min_samples_required: int = Field(default=10, ge=1)
    is_fresh: bool = Field(default=True)
    is_comparable: bool = Field(default=True)
    is_sufficient: bool = Field(default=True)
    is_unknown: bool = Field(default=False)
    is_stale: bool = Field(default=False)
    collected_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    summary: str = Field(default="")

    @classmethod
    def calculate(
        cls,
        *,
        baseline_err: float | None,
        canary_err: float | None,
        baseline_p95: float | None,
        canary_p95: float | None,
        baseline_p99: float | None = None,
        canary_p99: float | None = None,
        baseline_cpu: float | None = None,
        canary_cpu: float | None = None,
        baseline_mem: float | None = None,
        canary_mem: float | None = None,
        error_budget_consumed: float | None = None,
        sli_evaluations: dict[str, SLIEvaluation] | None = None,
        canary_crashloops: int = 0,
        canary_restarts: int = 0,
        sample_count: int = 0,
        min_samples: int = 10,
        is_fresh: bool = True,
        is_comparable: bool = True,
        is_unknown: bool = False,
        is_stale: bool = False,
        collected_at: datetime | None = None,
    ) -> CanaryMetricDifferential:
        """Deterministic calculation of error rate delta in pp and p95/p99 latency relative increase."""
        dt = ensure_utc(collected_at) or datetime.now(timezone.utc)

        if is_unknown or baseline_err is None or canary_err is None or baseline_p95 is None or canary_p95 is None:
            return cls(
                error_rate_delta_pp=None,
                latency_p95_relative_increase=None,
                latency_p99_relative_increase=None,
                baseline_error_rate=baseline_err,
                canary_error_rate=canary_err,
                baseline_p95_latency=baseline_p95,
                canary_p95_latency=canary_p95,
                baseline_p99_latency=baseline_p99,
                canary_p99_latency=canary_p99,
                baseline_cpu_utilisation_pct=baseline_cpu,
                canary_cpu_utilisation_pct=canary_cpu,
                baseline_memory_utilisation_pct=baseline_mem,
                canary_memory_utilisation_pct=canary_mem,
                error_budget_consumed_pct=error_budget_consumed,
                sli_evaluations=sli_evaluations or {},
                canary_crashloops=canary_crashloops,
                canary_restarts=canary_restarts,
                sample_count=sample_count,
                min_samples_required=min_samples,
                is_fresh=is_fresh,
                is_comparable=is_comparable,
                is_sufficient=(sample_count >= min_samples),
                is_unknown=True,
                is_stale=is_stale,
                collected_at=dt,
                summary="Telemetry unknown or incomplete.",
            )

        # 1. Error rate delta in percentage points
        delta_err = canary_err - baseline_err

        # 2. Latency relative increase (p95)
        if baseline_p95 > 0.0:
            rel_latency = (canary_p95 - baseline_p95) / baseline_p95
        else:
            rel_latency = 0.0

        # 3. Latency relative increase (p99)
        rel_p99: float | None = None
        if canary_p99 is not None and baseline_p99 is not None:
            if baseline_p99 > 0.0:
                rel_p99 = (canary_p99 - baseline_p99) / baseline_p99
            else:
                rel_p99 = 0.0

        is_sufficient = (sample_count >= min_samples)

        summary_parts = [
            f"Δerr={delta_err:+.2f}pp",
            f"Δlat_p95={rel_latency*100:+.1f}%",
        ]
        if rel_p99 is not None:
            summary_parts.append(f"Δlat_p99={rel_p99*100:+.1f}%")
        if canary_cpu is not None:
            summary_parts.append(f"cpu={canary_cpu:.1f}%")
        if canary_mem is not None:
            summary_parts.append(f"mem={canary_mem:.1f}%")
        if error_budget_consumed is not None:
            summary_parts.append(f"budget_consumed={error_budget_consumed:.1f}%")

        summary_parts.extend([
            f"crashloops={canary_crashloops}",
            f"samples={sample_count}/{min_samples}",
        ])

        return cls(
            error_rate_delta_pp=round(delta_err, 4),
            latency_p95_relative_increase=round(rel_latency, 4),
            latency_p99_relative_increase=round(rel_p99, 4) if rel_p99 is not None else None,
            baseline_error_rate=baseline_err,
            canary_error_rate=canary_err,
            baseline_p95_latency=baseline_p95,
            canary_p95_latency=canary_p95,
            baseline_p99_latency=baseline_p99,
            canary_p99_latency=canary_p99,
            baseline_cpu_utilisation_pct=baseline_cpu,
            canary_cpu_utilisation_pct=canary_cpu,
            baseline_memory_utilisation_pct=baseline_mem,
            canary_memory_utilisation_pct=canary_mem,
            error_budget_consumed_pct=error_budget_consumed,
            sli_evaluations=sli_evaluations or {},
            canary_crashloops=canary_crashloops,
            canary_restarts=canary_restarts,
            sample_count=sample_count,
            min_samples_required=min_samples,
            is_fresh=is_fresh,
            is_comparable=is_comparable,
            is_sufficient=is_sufficient,
            is_unknown=False,
            is_stale=is_stale,
            collected_at=dt,
            summary="; ".join(summary_parts),
        )


class RolloutStageEvaluation(BaseModel):
    """Immutable audit record of a stage telemetry evaluation."""

    model_config = ConfigDict(frozen=True)

    evaluation_id: str = Field(default_factory=lambda: f"eval-{uuid4().hex[:12]}")
    rollout_id: str = Field(...)
    tenant_id: str = Field(...)
    stage: RolloutStage = Field(...)
    stage_number: int = Field(...)
    decision: StageDecision = Field(...)
    differential: CanaryMetricDifferential = Field(...)
    consecutive_breaches: int = Field(default=0, ge=0)
    decision_reason: str = Field(...)
    evaluated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("evaluated_at", mode="before")
    @classmethod
    def _validate_evaluated_at(cls, v: datetime | None) -> datetime:
        return ensure_utc(v) or datetime.now(timezone.utc)


class RolloutStateTransition(BaseModel):
    """Immutable audit entry for a verified rollout state transition."""

    model_config = ConfigDict(frozen=True)

    transition_id: str = Field(default_factory=lambda: f"trans-{uuid4().hex[:12]}")
    rollout_id: str = Field(...)
    tenant_id: str = Field(...)
    from_state: RolloutState = Field(...)
    to_state: RolloutState = Field(...)
    idempotency_key: str | None = Field(default=None)
    reason: str | None = Field(default=None)
    evidence: dict[str, Any] | None = Field(default=None)
    operator_id: str | None = Field(default=None)
    transitioned_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("transitioned_at", mode="before")
    @classmethod
    def _validate_transitioned_at(cls, v: datetime | None) -> datetime:
        return ensure_utc(v) or datetime.now(timezone.utc)


class CanaryRollout(BaseModel):
    """
    Aggregate root for a Governed Progressive Delivery rollout.

    Tracks target workload, lifecycle state, current stage, requested versus
    verified routing weights, observation window, and telemetry evaluations.
    """

    model_config = ConfigDict(extra="ignore")

    rollout_id: str = Field(default_factory=lambda: f"ro-{uuid4().hex[:12]}")
    tenant_id: str = Field(...)
    workload_name: str = Field(...)
    namespace: str = Field(...)
    cluster: str = Field(default="minikube")
    environment: str = Field(...)
    current_stage: RolloutStage = Field(default=RolloutStage.STAGE_1_CANARY_10)
    current_state: RolloutState = Field(default=RolloutState.CREATED)
    target_image: str = Field(...)
    stable_image: str | None = Field(default=None)
    target_digest: str | None = Field(default=None)
    stable_digest: str | None = Field(default=None)
    canary_workload_name: str = Field(default="")
    routing_capability: RoutingCapability = Field(default=RoutingCapability.UNSUPPORTED)
    requested_weight: float = Field(default=10.0, ge=0.0, le=100.0)
    verified_weight: float | None = Field(default=None, ge=0.0, le=100.0)
    routing_status: RoutingVerificationStatus = Field(default=RoutingVerificationStatus.UNVERIFIED)
    routing_provider: str = Field(default="")
    is_approximation: bool = Field(default=False)
    task_id: str = Field(...)
    assessment_id: str | None = Field(default=None)
    observation_config: ObservationWindowConfig = Field(...)
    stage_started_at: datetime | None = Field(default=None)
    dwell_completed_at: datetime | None = Field(default=None)
    latest_decision: StageDecision | None = Field(default=None)
    latest_evaluation: RolloutStageEvaluation | None = Field(default=None)
    is_stale: bool = Field(default=False)
    is_unknown: bool = Field(default=False)
    recovery_status: str | None = Field(default=None)
    intervention_required: bool = Field(default=False)
    intervention_reason: str | None = Field(default=None)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at", "stage_started_at", "dwell_completed_at", mode="before")
    @classmethod
    def _validate_timestamps(cls, v: datetime | None) -> datetime | None:
        return ensure_utc(v)

    def model_post_init(self, __context: Any) -> None:
        if not self.canary_workload_name:
            object.__setattr__(self, "canary_workload_name", f"{self.workload_name}-canary")
        if self.routing_capability == RoutingCapability.REPLICA_RATIO_APPROXIMATION:
            object.__setattr__(self, "is_approximation", True)

    def get_traffic_display(self) -> str:
        """Return human-readable display of traffic allocation preserving epistemic truth."""
        if self.routing_capability == RoutingCapability.REPLICA_RATIO_APPROXIMATION:
            return f"Capacity Approximation: ~{self.requested_weight:.1f}% (not guaranteed traffic split)"
        elif self.routing_status == RoutingVerificationStatus.VERIFIED and self.verified_weight is not None:
            return f"Verified Active: {self.verified_weight:.1f}% ({self.routing_provider})"
        else:
            return f"Requested: {self.requested_weight:.1f}% [Unverified]"

    @property
    def is_traffic_split_verified(self) -> bool:
        """True only when real weighted data-plane traffic splitting is verified (not an approximation)."""
        return (
            self.routing_status == RoutingVerificationStatus.VERIFIED
            and not self.is_approximation
            and self.routing_capability == RoutingCapability.REAL_WEIGHTED_TRAFFIC_SPLITTING
        )

    @property
    def is_capacity_approximated(self) -> bool:
        """True when routing is based on pod replica ratio capacity approximation."""
        return (
            self.is_approximation
            or self.routing_capability == RoutingCapability.REPLICA_RATIO_APPROXIMATION
        )

    def scrubbed_dict(self) -> dict[str, Any]:
        """Serialize rollout to dictionary with credentials and secrets recursively scrubbed."""
        data = self.model_dump(mode="json")
        return scrub_credentials(data)


# ---------------------------------------------------------------------------
# Multi-Cluster Canary Progression Models
# ---------------------------------------------------------------------------


class MultiClusterProgressionStrategy(StrEnum):
    """
    Progression strategy across multiple target clusters.

    - SEQUENTIAL: Canary wave rollout. First cluster is promoted through all stages
      to completion before next cluster begins, maximizing blast-radius containment.
    - COORDINATED: Phased lockstep rollout. All clusters advance stage-by-stage
      together, requiring all clusters to satisfy SLIs before advancing to the next weight.
    """

    SEQUENTIAL = "SEQUENTIAL"
    COORDINATED = "COORDINATED"


class MultiClusterRolloutState(StrEnum):
    """
    Aggregate lifecycle state across multiple cluster rollouts.
    """

    PENDING = "PENDING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    PROGRESSING = "PROGRESSING"
    COMPLETED = "COMPLETED"
    ABORTED = "ABORTED"
    PARTIAL_FAILURE_ABORTED = "PARTIAL_FAILURE_ABORTED"
    FAILED = "FAILED"


class ClusterCanaryStatus(BaseModel):
    """Status of canary rollout in a specific cluster."""

    cluster: str = Field(...)
    rollout_id: str | None = Field(default=None)
    state: RolloutState = Field(default=RolloutState.CREATED)
    current_stage: RolloutStage = Field(default=RolloutStage.STAGE_1_CANARY_10)
    verified_weight: float | None = Field(default=None)
    latest_decision: StageDecision | None = Field(default=None)
    telemetry_status: str | None = Field(default=None, description="Observation / telemetry status: healthy, missing, stale, query_failure, invalid, collecting, unknown")
    sli_evaluations: dict[str, str] = Field(default_factory=dict, description="Status per SLI metric name, e.g. {'error_rate': 'healthy'}")
    progression_status: str | None = Field(default=None, description="Progression state: waiting, eligible, aborted, recovering, promoting, completed")
    is_stale: bool = Field(default=False, description="True if telemetry is stale")
    query_failure: bool = Field(default=False, description="True if telemetry query failed")
    error: str | None = Field(default=None)
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("updated_at", mode="before")
    @classmethod
    def _validate_timestamps(cls, v: datetime | None) -> datetime | None:
        return ensure_utc(v)


class MultiClusterCanaryPlan(BaseModel):
    """Configuration plan for multi-cluster canary delivery."""

    plan_id: str = Field(default_factory=lambda: f"mcplan-{uuid4().hex[:12]}")
    tenant_id: str = Field(..., min_length=1)
    workload_name: str = Field(..., min_length=1)
    target_image: str = Field(..., min_length=1)
    stable_image: str = Field(..., min_length=1)
    clusters: list[str] = Field(..., min_length=1)
    namespace: str = Field(default="development")
    environment: str = Field(default="development")
    strategy: MultiClusterProgressionStrategy = Field(
        default=MultiClusterProgressionStrategy.SEQUENTIAL
    )
    observation_config: ObservationWindowConfig | None = Field(default=None)
    operator_id: str | None = Field(default=None)
    metadata: dict[str, Any] = Field(default_factory=dict)
    plan_fingerprint: str | None = Field(default=None)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", mode="before")
    @classmethod
    def _validate_timestamps(cls, v: datetime | None) -> datetime | None:
        return ensure_utc(v)

    def compute_fingerprint(self) -> str:
        """Deterministic cryptographic SHA-256 fingerprint of the governed plan specification."""
        import hashlib
        import json
        spec = {
            "tenant_id": self.tenant_id,
            "workload_name": self.workload_name,
            "target_image": self.target_image,
            "stable_image": self.stable_image,
            "clusters": sorted(self.clusters),
            "namespace": self.namespace,
            "environment": self.environment,
            "strategy": self.strategy.value if hasattr(self.strategy, "value") else str(self.strategy),
        }
        encoded = json.dumps(spec, sort_keys=True).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def model_post_init(self, __context: Any) -> None:
        if self.plan_fingerprint is None:
            self.plan_fingerprint = self.compute_fingerprint()


class MultiClusterCanaryAggregate(BaseModel):
    """Aggregate root tracking multi-cluster canary execution state."""

    plan_id: str = Field(...)
    tenant_id: str = Field(...)
    workload_name: str = Field(...)
    strategy: MultiClusterProgressionStrategy = Field(...)
    state: MultiClusterRolloutState = Field(default=MultiClusterRolloutState.PENDING)
    target_clusters: list[str] = Field(default_factory=list)
    active_cluster_index: int = Field(default=0)
    cluster_statuses: dict[str, ClusterCanaryStatus] = Field(default_factory=dict)
    failure_reason: str | None = Field(default=None)
    plan_fingerprint: str | None = Field(default=None)
    approval_id: str | None = Field(default=None)
    approval_status: str | None = Field(default=None)
    requires_approval: bool = Field(default=False)
    risk_level: str | None = Field(default=None)
    governance_reasons: list[str] = Field(default_factory=list)
    simulation_passed: bool | None = Field(default=None)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("created_at", "updated_at", mode="before")
    @classmethod
    def _validate_timestamps(cls, v: datetime | None) -> datetime | None:
        return ensure_utc(v)
