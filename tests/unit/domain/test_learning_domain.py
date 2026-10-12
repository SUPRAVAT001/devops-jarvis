"""
Unit tests for M6 Phase 1 Continuous Learning & Prediction Accuracy domain models.

Verifies:
- ObservationWindowHorizon enum semantics (5m, 15m, 60m)
- PredictionAccuracyTier enum semantics
- Invalid enum values rejected
- ObservedWorkloadTelemetry bounds, digest validation, UTC normalization, and UNKNOWN/STALE flags
- PostChangeVerification structure, extra-field prohibition, and advisory disclaimer
- PredictionAccuracyScore closed-form bounds [0.0, 1.0] and signed calibration drift [-1.0, 1.0]
- Score values outside bounds strictly rejected
- CalibrationRecord aggregate root with unique assessment link and advisory disclaimer
"""

from datetime import datetime, timezone
import pytest
from pydantic import ValidationError

from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    CalibrationRecord,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PostChangeVerification,
    PredictionAccuracyScore,
    PredictionAccuracyTier,
)

VALID_SHA256 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
INVALID_SHA = "not-a-valid-sha"


# ---------------------------------------------------------------------------
# Horizon & Accuracy Tier Tests
# ---------------------------------------------------------------------------


def test_observation_window_horizon_values():
    """Verify supported observation horizons."""
    assert ObservationWindowHorizon.IMMEDIATE_5M == "5m"
    assert ObservationWindowHorizon.PROPAGATION_15M == "15m"
    assert ObservationWindowHorizon.EQUILIBRIUM_60M == "60m"

    assert ObservationWindowHorizon("5m") == ObservationWindowHorizon.IMMEDIATE_5M
    assert ObservationWindowHorizon("15m") == ObservationWindowHorizon.PROPAGATION_15M
    assert ObservationWindowHorizon("60m") == ObservationWindowHorizon.EQUILIBRIUM_60M

    with pytest.raises(ValueError):
        ObservationWindowHorizon("30m")

    with pytest.raises(ValueError):
        ObservationWindowHorizon("invalid")


def test_prediction_accuracy_tier_values():
    """Verify supported prediction accuracy tiers."""
    assert PredictionAccuracyTier.EXACT_CALIBRATION == "EXACT_CALIBRATION"
    assert PredictionAccuracyTier.OVERESTIMATE == "OVERESTIMATE"
    assert PredictionAccuracyTier.UNDERESTIMATE == "UNDERESTIMATE"
    assert PredictionAccuracyTier.INCONCLUSIVE == "INCONCLUSIVE"

    with pytest.raises(ValueError):
        PredictionAccuracyTier("RANDOM_TIER")


# ---------------------------------------------------------------------------
# ObservedWorkloadTelemetry Tests
# ---------------------------------------------------------------------------


def test_observed_telemetry_valid():
    """Verify valid telemetry instantiation and default behaviors."""
    telemetry = ObservedWorkloadTelemetry(
        workload_name="order-service",
        namespace="production",
        environment="production",
        is_healthy=True,
        observed_replicas=3,
        ready_replicas=3,
        crash_loop_count=0,
        restart_count=0,
        container_image_digest=VALID_SHA256,
        cpu_utilization_ratio=0.45,
        memory_utilization_ratio=0.62,
        error_rate_5xx_percent=0.05,
        p95_latency_ms=85.0,
        is_stale=False,
        is_unknown=False,
    )
    assert telemetry.workload_name == "order-service"
    assert telemetry.container_image_digest == VALID_SHA256
    assert telemetry.telemetry_observed_at.tzinfo == timezone.utc
    assert not telemetry.is_stale
    assert not telemetry.is_unknown


def test_observed_telemetry_invalid_digest_rejected():
    """Verify invalid container image digest format is rejected."""
    with pytest.raises(ValidationError, match="Invalid image digest format"):
        ObservedWorkloadTelemetry(
            workload_name="order-service",
            namespace="production",
            environment="production",
            is_healthy=True,
            container_image_digest=INVALID_SHA,
        )


def test_observed_telemetry_bounds_validation():
    """Verify negative replicas, ratios, and out-of-bound percentages are rejected."""
    # Negative replicas
    with pytest.raises(ValidationError):
        ObservedWorkloadTelemetry(
            workload_name="order-service",
            namespace="production",
            environment="production",
            is_healthy=True,
            ready_replicas=-1,
        )

    # Negative CPU ratio
    with pytest.raises(ValidationError):
        ObservedWorkloadTelemetry(
            workload_name="order-service",
            namespace="production",
            environment="production",
            is_healthy=True,
            cpu_utilization_ratio=-0.1,
        )

    # 5xx percentage > 100
    with pytest.raises(ValidationError):
        ObservedWorkloadTelemetry(
            workload_name="order-service",
            namespace="production",
            environment="production",
            is_healthy=True,
            error_rate_5xx_percent=101.5,
        )


def test_observed_telemetry_unknown_and_stale_semantics():
    """Verify epistemic UNKNOWN and STALE states are preserved without coercion."""
    telemetry = ObservedWorkloadTelemetry(
        workload_name="legacy-backend",
        namespace="production",
        environment="production",
        is_healthy=False,
        is_unknown=True,
        is_stale=True,
    )
    assert telemetry.is_unknown is True
    assert telemetry.is_stale is True
    # Verify no fake defaults like None coerced to 0.0
    assert telemetry.cpu_utilization_ratio is None
    assert telemetry.memory_utilization_ratio is None
    assert telemetry.error_rate_5xx_percent is None


def test_observed_telemetry_extra_forbidden():
    """Verify extra properties are forbidden."""
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        ObservedWorkloadTelemetry(
            workload_name="order-service",
            namespace="production",
            environment="production",
            is_healthy=True,
            speculative_future_field="forbidden",
        )


# ---------------------------------------------------------------------------
# PostChangeVerification Tests
# ---------------------------------------------------------------------------


def make_valid_telemetry() -> ObservedWorkloadTelemetry:
    return ObservedWorkloadTelemetry(
        workload_name="order-service",
        namespace="production",
        environment="production",
        is_healthy=True,
        observed_replicas=3,
        ready_replicas=3,
        container_image_digest=VALID_SHA256,
        cpu_utilization_ratio=0.5,
        memory_utilization_ratio=0.7,
        error_rate_5xx_percent=0.01,
        p95_latency_ms=50.0,
    )


def test_post_change_verification_valid():
    """Verify valid PostChangeVerification creation and required fields."""
    target_telemetry = make_valid_telemetry()
    verification = PostChangeVerification(
        tenant_id="tenant-123",
        assessment_id="pca-456",
        action_id="act-789",
        task_id="tsk-101",
        workload_name="order-service",
        target_environment="production",
        horizon=ObservationWindowHorizon.IMMEDIATE_5M,
        target_telemetry=target_telemetry,
        affected_dependencies_telemetry=[],
        observed_blast_radius=BlastRadiusClassification.NAMESPACE,
        digest_divergence_detected=False,
        unpredicted_dependency_failures=[],
        unpredicted_downstream_degradations=[],
        unexpected_crashloops=0,
        deployment_execution_succeeded=True,
        rollback_occurred=False,
        is_telemetry_complete=True,
    )
    assert verification.tenant_id == "tenant-123"
    assert verification.assessment_id == "pca-456"
    assert verification.horizon == ObservationWindowHorizon.IMMEDIATE_5M
    assert verification.deployment_execution_succeeded is True
    assert verification.rollback_occurred is False
    assert verification.advisory_disclaimer == M6_ADVISORY_DISCLAIMER
    assert verification.evaluated_at.tzinfo == timezone.utc


def test_post_change_verification_missing_required_identities():
    """Verify omission of tenant_id, assessment_id, or workload_name is rejected."""
    target_telemetry = make_valid_telemetry()

    with pytest.raises(ValidationError):
        PostChangeVerification(
            tenant_id="",  # min_length=1
            assessment_id="pca-456",
            action_id="act-789",
            task_id="tsk-101",
            workload_name="order-service",
            target_environment="production",
            horizon=ObservationWindowHorizon.IMMEDIATE_5M,
            target_telemetry=target_telemetry,
            observed_blast_radius=BlastRadiusClassification.NAMESPACE,
            deployment_execution_succeeded=True,
        )


def test_post_change_verification_extra_forbidden():
    """Verify extra attributes are strictly rejected."""
    target_telemetry = make_valid_telemetry()
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        PostChangeVerification(
            tenant_id="tenant-123",
            assessment_id="pca-456",
            action_id="act-789",
            task_id="tsk-101",
            workload_name="order-service",
            target_environment="production",
            horizon=ObservationWindowHorizon.IMMEDIATE_5M,
            target_telemetry=target_telemetry,
            observed_blast_radius=BlastRadiusClassification.NAMESPACE,
            deployment_execution_succeeded=True,
            arbitrary_extra_field=123,
        )


# ---------------------------------------------------------------------------
# PredictionAccuracyScore Tests
# ---------------------------------------------------------------------------


def test_prediction_accuracy_score_valid():
    """Verify valid accuracy score bounds and fields."""
    score = PredictionAccuracyScore(
        tenant_id="tenant-123",
        assessment_id="pca-456",
        blast_radius_accuracy=0.95,
        dependency_health_accuracy=1.0,
        provenance_accuracy=1.0,
        stability_forecast_accuracy=0.88,
        overall_accuracy_score=0.94,
        accuracy_tier=PredictionAccuracyTier.EXACT_CALIBRATION,
        calibration_drift=0.05,
        deviation_summary="Near exact calibration; observed metric impact matched forecast.",
        key_deviations=[],
    )
    assert score.overall_accuracy_score == 0.94
    assert score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION
    assert score.calibration_drift == 0.05
    assert score.computed_at.tzinfo == timezone.utc


@pytest.mark.parametrize(
    "field_name,bad_val",
    [
        ("blast_radius_accuracy", -0.01),
        ("blast_radius_accuracy", 1.01),
        ("dependency_health_accuracy", -0.5),
        ("dependency_health_accuracy", 1.2),
        ("provenance_accuracy", -0.1),
        ("provenance_accuracy", 1.1),
        ("stability_forecast_accuracy", -0.05),
        ("stability_forecast_accuracy", 1.05),
        ("overall_accuracy_score", -0.01),
        ("overall_accuracy_score", 1.01),
        ("calibration_drift", -1.05),
        ("calibration_drift", 1.05),
    ],
)
def test_prediction_accuracy_score_bounds_rejected(field_name, bad_val):
    """Verify all component scores in [0.0, 1.0] and drift in [-1.0, 1.0]."""
    valid_kwargs = {
        "tenant_id": "tenant-123",
        "assessment_id": "pca-456",
        "blast_radius_accuracy": 0.8,
        "dependency_health_accuracy": 0.8,
        "provenance_accuracy": 0.8,
        "stability_forecast_accuracy": 0.8,
        "overall_accuracy_score": 0.8,
        "accuracy_tier": PredictionAccuracyTier.EXACT_CALIBRATION,
        "calibration_drift": 0.0,
        "deviation_summary": "Test deviation summary",
    }
    valid_kwargs[field_name] = bad_val
    with pytest.raises(ValidationError):
        PredictionAccuracyScore(**valid_kwargs)


# ---------------------------------------------------------------------------
# CalibrationRecord Tests
# ---------------------------------------------------------------------------


def make_valid_accuracy_score() -> PredictionAccuracyScore:
    return PredictionAccuracyScore(
        tenant_id="tenant-123",
        assessment_id="pca-456",
        blast_radius_accuracy=0.90,
        dependency_health_accuracy=0.90,
        provenance_accuracy=1.0,
        stability_forecast_accuracy=0.90,
        overall_accuracy_score=0.91,
        accuracy_tier=PredictionAccuracyTier.EXACT_CALIBRATION,
        calibration_drift=0.02,
        deviation_summary="Observed metrics closely matched pre-change predictions.",
    )


def test_calibration_record_valid():
    """Verify CalibrationRecord aggregate root with unique assessment link."""
    score = make_valid_accuracy_score()
    record = CalibrationRecord(
        tenant_id="tenant-123",
        workload_name="order-service",
        environment="production",
        assessment_id="pca-456",
        accuracy_score=score,
        historical_pattern_id="hist-pattern-789",
        learning_record_id="learn-rec-001",
        operator_feedback_notes="Confirmed stable post-deployment.",
        advisory_recommendation="Maintain current blast radius thresholds for order-service.",
    )
    assert record.tenant_id == "tenant-123"
    assert record.workload_name == "order-service"
    assert record.assessment_id == "pca-456"
    assert record.accuracy_score.overall_accuracy_score == 0.91
    assert record.advisory_disclaimer == M6_ADVISORY_DISCLAIMER
    assert record.created_at.tzinfo == timezone.utc


def test_calibration_record_extra_forbidden():
    """Verify extra attributes are strictly rejected."""
    score = make_valid_accuracy_score()
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        CalibrationRecord(
            tenant_id="tenant-123",
            workload_name="order-service",
            environment="production",
            assessment_id="pca-456",
            accuracy_score=score,
            advisory_recommendation="Rec",
            speculative_authority_field=True,
        )
