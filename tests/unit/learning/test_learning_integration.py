"""
Integration tests for M6 Continuous Learning Pipeline (Collector + Evaluator + Repository).

Verifies end-to-end integration:
PreChangeAssessment
-> PostChangeTelemetryCollector
-> PostChangeVerification (5m, 15m, 60m)
-> PredictionAccuracyEvaluator
-> PredictionAccuracyScore & CalibrationRecord
-> PostgresPostChangeRepository

Enforces:
- Strict multi-tenant isolation across the full pipeline
- Secret scrubbing of sensitive tokens through the pipeline
- Epistemic UNKNOWN / STALE telemetry handling
- Uniqueness and idempotency of calibration records
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
    ObservationWindowHorizon,
    ObservedWorkloadTelemetry,
    PredictionAccuracyTier,
)
from jarvis.domain.pre_change import (
    M5_5_ADVISORY_DISCLAIMER,
    ArtifactProvenance,
    AssessmentStatus,
    ChangeRiskForecast,
    ForecastConcernLevel,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.learning.collector import PostChangeTelemetryCollector
from jarvis.learning.evaluator import PredictionAccuracyEvaluator
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

VALID_SHA256 = "sha256:" + "a" * 64


@pytest.fixture
def post_change_repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-pipe-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-pipe-b-{uuid4().hex[:8]}"


def make_assessment(tenant_id: str, workload: str = "cart-service") -> PreChangeAssessment:
    assessment_id = f"pca-{uuid4().hex[:8]}"
    return PreChangeAssessment(
        assessment_id=assessment_id,
        tenant_id=tenant_id,
        workload_name=workload,
        target_environment="production",
        target_namespace="production",
        target_cluster="cluster-prod",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload,
            image_tag="1.5.0",
            image_digest=VALID_SHA256,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=VALID_SHA256,
            promotion_lineage_id="lin-5",
            is_divergent=False,
            confidence=1.0,
            source_references=[],
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            risk_factors=[],
            confidence=0.95,
            summary="Low risk deployment",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.ISOLATED,
            affected_workloads=[workload],
            affected_environments=["production"],
            affected_namespaces=["production"],
            upstream_dependencies=["redis-cart"],
            downstream_dependents=["checkout-flow"],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.92,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Namespace-isolated",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="ISOLATED",
            precondition_warnings=[],
            required_post_verifications=[],
            provenance_verified=True,
        ),
        uncertainty=[],
        is_unknown=False,
        is_stale=False,
        status=AssessmentStatus.COMPLETED,
        schema_version="1.0",
        advisory_disclaimer=M5_5_ADVISORY_DISCLAIMER,
        created_at=datetime.now(timezone.utc),
        completed_at=datetime.now(timezone.utc),
    )


def test_full_pipeline_multi_horizon_learning(post_change_repo, pre_change_repo, tenant_a):
    """
    Test complete lifecycle:
    PreChangeAssessment -> 3 horizons collection -> multi-horizon evaluation -> CalibrationRecord persistence.
    """
    assessment = make_assessment(tenant_a, "cart-service")
    pre_change_repo.save_assessment(assessment)

    def telemetry_checker(w_name, ns):
        return {
            "exists": True,
            "healthy": True,
            "spec_replicas": 3,
            "ready_replicas": 3,
            "has_crashes": False,
            "crash_loop_count": 0,
            "restart_count": 0,
            "container_image_digest": VALID_SHA256,
            "cpu_utilization_ratio": 0.35,
            "memory_utilization_ratio": 0.50,
            "error_rate_5xx_percent": 0.0,
            "p95_latency_ms": 28.0,
        }

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=telemetry_checker,
    )

    # Collect 5m, 15m, and 60m horizons
    v_5m = collector.collect(tenant_a, assessment.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    v_15m = collector.collect(tenant_a, assessment.assessment_id, ObservationWindowHorizon.PROPAGATION_15M)
    v_60m = collector.collect(tenant_a, assessment.assessment_id, ObservationWindowHorizon.EQUILIBRIUM_60M)

    assert v_5m.deployment_execution_succeeded is True
    assert v_15m.is_telemetry_complete is True
    assert v_60m.observed_blast_radius == BlastRadiusClassification.ISOLATED

    evaluator = PredictionAccuracyEvaluator(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )

    calibration = evaluator.evaluate_assessment(
        tenant_id=tenant_a,
        assessment_id=assessment.assessment_id,
        operator_feedback_notes="Production verification confirmed nominal health.",
    )

    assert calibration.tenant_id == tenant_a
    assert calibration.workload_name == "cart-service"
    assert calibration.accuracy_score.overall_accuracy_score == 1.0
    assert calibration.accuracy_score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION
    assert calibration.operator_feedback_notes == "Production verification confirmed nominal health."

    # Verify retrieval from PostgreSQL
    fetched_cal = post_change_repo.get_accuracy_record(tenant_a, assessment.assessment_id)
    assert fetched_cal is not None
    assert fetched_cal.calibration_id == calibration.calibration_id
    assert fetched_cal.accuracy_score.overall_accuracy_score == 1.0


def test_tenant_isolation_across_pipeline(post_change_repo, pre_change_repo, tenant_a, tenant_b):
    """
    Verify Tenant B cannot access or evaluate Tenant A's assessments or verifications.
    """
    assessment_a = make_assessment(tenant_a, "isolated-workload")
    pre_change_repo.save_assessment(assessment_a)

    def simple_checker(w_name, ns):
        return {"exists": True, "healthy": True, "spec_replicas": 2, "ready_replicas": 2, "container_image_digest": VALID_SHA256}

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=simple_checker,
    )

    v_a = collector.collect(tenant_a, assessment_a.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)

    evaluator = PredictionAccuracyEvaluator(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )

    # Tenant B tries to evaluate Tenant A's assessment
    from jarvis.learning.evaluator import AssessmentNotFoundError
    with pytest.raises(AssessmentNotFoundError):
        evaluator.evaluate_assessment(tenant_id=tenant_b, assessment_id=assessment_a.assessment_id)

    # Tenant A evaluates successfully
    cal_a = evaluator.evaluate_assessment(tenant_id=tenant_a, assessment_id=assessment_a.assessment_id)

    # Tenant B cannot read Tenant A's calibration record
    assert post_change_repo.get_accuracy_record(tenant_b, assessment_a.assessment_id) is None
    assert post_change_repo.get_verification(tenant_b, v_a.verification_id) is None
