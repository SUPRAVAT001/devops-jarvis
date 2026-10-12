"""
M6 Phase 1 — Continuous Learning, Post-Change Telemetry Verification & Prediction Accuracy Domain Models.

Defines typed, immutable, tenant-scoped domain models for:
- ObservationWindowHorizon: Temporal observation evaluation horizons (5m, 15m, 60m)
- PredictionAccuracyTier: Categorical calibration tiers (EXACT_CALIBRATION, OVERESTIMATE, UNDERESTIMATE, INCONCLUSIVE)
- ObservedWorkloadTelemetry: Point-in-time infrastructure metrics snapshot
- PostChangeVerification: Observed post-execution state compared against a specific horizon
- PredictionAccuracyScore: Quantitative mathematical accuracy and calibration evaluation
- CalibrationRecord: Durable learning and calibration record connecting predictions to outcomes

CRITICAL ARCHITECTURAL RULES:
1. ADVISORY ONLY: M6 continuous learning produces analytical forecasts and calibration records.
   It NEVER authorizes, approves, rejects, executes, promotes, or rolls back changes.
2. NOT AN EXECUTION VERIFIER: Existing RecoveryEvaluator remains the sole authority for
   determining whether a deployment succeeded or failed. M6 evaluates prediction accuracy.
3. DECOUPLED SUCCESS VS ACCURACY: A deployment can succeed while being poorly predicted,
   or fail while having its failure accurately forecast.
4. DETERMINISTIC FACTS: Component and composite accuracy scores are closed-form arithmetic.
5. NO CREDENTIALS: All secrets, tokens, keys, and credentials are scrubbed.
6. TENANT ISOLATION: Strictly enforced on every model and query.
7. UNKNOWN != SAFE & STALE != FRESH: Missing or stale telemetry is explicitly tagged and
   never coerced into healthy or accurate scores.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

from jarvis.domain.graph import (
    BlastRadiusClassification,
    validate_image_digest,
)

# ---------------------------------------------------------------------------
# Mandatory Advisory Disclaimer
# ---------------------------------------------------------------------------

M6_ADVISORY_DISCLAIMER: str = (
    "ADVISORY ONLY: Post-change continuous learning and prediction accuracy scores "
    "are informational analytical evaluations. They do not authorize, approve, reject, "
    "execute, promote, or rollback infrastructure changes. All actions remain subject "
    "to the governed M1 execution pipeline."
)


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class ObservationWindowHorizon(StrEnum):
    """Temporal evaluation horizons for post-change telemetry."""

    IMMEDIATE_5M = "5m"      # Immediate deployment settling, crashloops, OOMs
    PROPAGATION_15M = "15m"  # Downstream dependency propagation, queue latency
    EQUILIBRIUM_60M = "60m"  # Sustained traffic equilibrium and memory leak checks


class PredictionAccuracyTier(StrEnum):
    """Categorical classification of prediction calibration."""

    EXACT_CALIBRATION = "EXACT_CALIBRATION"        # Predicted blast & outcome match observations
    OVERESTIMATE = "OVERESTIMATE"                  # Predicted high risk, but change had minimal impact
    UNDERESTIMATE = "UNDERESTIMATE"                # Predicted low risk, but change triggered broad degradation
    INCONCLUSIVE = "INCONCLUSIVE"                  # Telemetry was missing, stale, or incomplete


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Observed Workload Telemetry
# ---------------------------------------------------------------------------


class ObservedWorkloadTelemetry(BaseModel):
    """
    Point-in-time observed infrastructure telemetry snapshot for a target or dependent workload.
    """

    model_config = ConfigDict(extra="forbid")

    workload_name: str = Field(
        ...,
        min_length=1,
        description="Name of the observed Kubernetes workload.",
    )
    namespace: str = Field(
        ...,
        min_length=1,
        description="Kubernetes namespace.",
    )
    environment: str = Field(
        ...,
        min_length=1,
        description="Deployment environment (development, staging, production).",
    )
    is_healthy: bool = Field(
        ...,
        description="Whether the workload was observed healthy at snapshot time.",
    )
    observed_replicas: int = Field(
        default=0,
        ge=0,
        description="Total desired/observed replicas in cluster.",
    )
    ready_replicas: int = Field(
        default=0,
        ge=0,
        description="Count of ready/running pods.",
    )
    crash_loop_count: int = Field(
        default=0,
        ge=0,
        description="Count of pods in CrashLoopBackOff state.",
    )
    restart_count: int = Field(
        default=0,
        ge=0,
        description="Cumulative container restart count across pods.",
    )
    container_image_digest: str | None = Field(
        default=None,
        description="Observed container image digest from pod status (sha256:<64 hex>).",
    )
    cpu_utilization_ratio: float | None = Field(
        default=None,
        ge=0.0,
        description="Observed CPU utilization ratio (e.g. 0.45 = 45% of request).",
    )
    memory_utilization_ratio: float | None = Field(
        default=None,
        ge=0.0,
        description="Observed Memory utilization ratio (e.g. 0.82 = 82% of limit).",
    )
    error_rate_5xx_percent: float | None = Field(
        default=None,
        ge=0.0,
        le=100.0,
        description="Observed 5xx HTTP error rate percentage (0.0 to 100.0).",
    )
    p95_latency_ms: float | None = Field(
        default=None,
        ge=0.0,
        description="Observed p95 request latency in milliseconds.",
    )
    telemetry_observed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when telemetry was collected.",
    )
    is_stale: bool = Field(
        default=False,
        description="True if telemetry exceeds freshness window threshold.",
    )
    is_unknown: bool = Field(
        default=False,
        description="True if telemetry represents an unknown or unindexed state.",
    )

    @field_validator("telemetry_observed_at")
    @classmethod
    def validate_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v) or datetime.now(timezone.utc)

    @field_validator("container_image_digest")
    @classmethod
    def validate_digest(cls, v: str | None) -> str | None:
        return validate_image_digest(v)


# ---------------------------------------------------------------------------
# Post-Change Verification
# ---------------------------------------------------------------------------


class PostChangeVerification(BaseModel):
    """
    Observed post-execution state compared against a specific evaluation horizon.
    Correlates post-change telemetry with pre-change assessment expectations.
    """

    model_config = ConfigDict(extra="forbid")

    verification_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this post-change verification record.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Tenant that owns the change and evaluation.",
    )
    assessment_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the baseline PreChangeAssessment.",
    )
    action_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the executed deployment action.",
    )
    task_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the originating orchestration task.",
    )
    workload_name: str = Field(
        ...,
        min_length=1,
        description="Target workload evaluated.",
    )
    target_environment: str = Field(
        ...,
        min_length=1,
        description="Target environment.",
    )
    horizon: ObservationWindowHorizon = Field(
        ...,
        description="Evaluation horizon window (5m, 15m, 60m).",
    )

    # Observed Infrastructure Telemetry
    target_telemetry: ObservedWorkloadTelemetry = Field(
        ...,
        description="Observed telemetry of the target workload.",
    )
    affected_dependencies_telemetry: list[ObservedWorkloadTelemetry] = Field(
        default_factory=list,
        description="Observed telemetry of upstream and downstream dependencies.",
    )
    observed_blast_radius: BlastRadiusClassification = Field(
        ...,
        description="Observed aggregate blast radius classification.",
    )

    # Discrepancy Detections
    digest_divergence_detected: bool = Field(
        default=False,
        description="True if observed image digest diverged from pre-change assessment.",
    )
    unpredicted_dependency_failures: list[str] = Field(
        default_factory=list,
        description="Upstream dependency failures that were not predicted pre-change.",
    )
    unpredicted_downstream_degradations: list[str] = Field(
        default_factory=list,
        description="Downstream dependent degradations that were not predicted pre-change.",
    )
    unexpected_crashloops: int = Field(
        default=0,
        ge=0,
        description="Unexpected crashloop pod count observed.",
    )

    # Execution vs Prediction Reality
    deployment_execution_succeeded: bool = Field(
        ...,
        description="Whether the deployment recovered successfully according to RecoveryEvaluator.",
    )
    rollback_occurred: bool = Field(
        default=False,
        description="Whether rollback was triggered during or after change execution.",
    )
    is_telemetry_complete: bool = Field(
        default=True,
        description="True if all required telemetry streams were available and fresh.",
    )
    uncertainty_reasons: list[str] = Field(
        default_factory=list,
        description="Reasons for incomplete telemetry, missing topology, or stale metrics.",
    )
    advisory_disclaimer: str = Field(
        default=M6_ADVISORY_DISCLAIMER,
        description="Mandatory non-bypass advisory disclaimer.",
    )
    evaluated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when post-change verification was evaluated.",
    )

    @field_validator("evaluated_at")
    @classmethod
    def validate_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v) or datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Prediction Accuracy Score
# ---------------------------------------------------------------------------


class PredictionAccuracyScore(BaseModel):
    """
    Quantitative mathematical assessment of how well PreChangeAssessment predicted reality.
    All component scores are closed-form arithmetic in [0.0, 1.0].
    """

    model_config = ConfigDict(extra="forbid")

    accuracy_score_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this accuracy score calculation.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Tenant that owns the evaluation.",
    )
    assessment_id: str = Field(
        ...,
        min_length=1,
        description="Identifier of the baseline PreChangeAssessment.",
    )

    # Component Accuracies (0.0 = total discrepancy, 1.0 = exact match)
    blast_radius_accuracy: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Accuracy of predicted blast radius versus observed reality.",
    )
    dependency_health_accuracy: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Accuracy of predicted dependency safety versus observed dependency health.",
    )
    provenance_accuracy: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Accuracy of artifact provenance verification versus deployed container digest.",
    )
    stability_forecast_accuracy: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Accuracy of forecast concern level versus actual workload stability.",
    )

    # Composite Score
    overall_accuracy_score: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Weighted composite accuracy score in [0.0, 1.0].",
    )
    accuracy_tier: PredictionAccuracyTier = Field(
        ...,
        description="Categorical calibration classification.",
    )
    calibration_drift: float = Field(
        ...,
        ge=-1.0,
        le=1.0,
        description="Signed calibration drift: positive = overestimated risk, negative = underestimated risk.",
    )

    # Explanatory Notes
    deviation_summary: str = Field(
        ...,
        min_length=1,
        description="Human-readable explanation of accuracy and deviations.",
    )
    key_deviations: list[str] = Field(
        default_factory=list,
        description="List of specific identified discrepancies between prediction and reality.",
    )
    computed_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when accuracy score was computed.",
    )

    @field_validator("computed_at")
    @classmethod
    def validate_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v) or datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Calibration Record (Aggregate Root for Durable Learning)
# ---------------------------------------------------------------------------


class CalibrationRecord(BaseModel):
    """
    Durable calibration record connecting PreChangeAssessment to post-change learning.
    Serves as first-class input to M4.2 organizational memory and post-incident learning.
    """

    model_config = ConfigDict(extra="forbid")

    calibration_id: str = Field(
        default_factory=lambda: str(uuid4()),
        description="Unique identifier for this calibration record.",
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        description="Tenant that owns this record.",
    )
    workload_name: str = Field(
        ...,
        min_length=1,
        description="Workload name.",
    )
    environment: str = Field(
        ...,
        min_length=1,
        description="Environment name.",
    )
    assessment_id: str = Field(
        ...,
        min_length=1,
        description="Associated PreChangeAssessment ID (unique).",
    )
    accuracy_score: PredictionAccuracyScore = Field(
        ...,
        description="Quantitative accuracy evaluation.",
    )
    historical_pattern_id: str | None = Field(
        default=None,
        description="Matching historical incident pattern ID if applicable.",
    )
    learning_record_id: str | None = Field(
        default=None,
        description="Associated PostMortemLearningRecord ID if applicable.",
    )
    operator_feedback_notes: str | None = Field(
        default=None,
        description="Optional human operator feedback or calibration notes.",
    )
    advisory_recommendation: str = Field(
        ...,
        min_length=1,
        description="Actionable advisory suggestion for future change assessments.",
    )
    advisory_disclaimer: str = Field(
        default=M6_ADVISORY_DISCLAIMER,
        description="Mandatory advisory disclaimer.",
    )
    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Timestamp when calibration record was created.",
    )

    @field_validator("created_at")
    @classmethod
    def validate_utc(cls, v: datetime) -> datetime:
        return _ensure_utc(v) or datetime.now(timezone.utc)
