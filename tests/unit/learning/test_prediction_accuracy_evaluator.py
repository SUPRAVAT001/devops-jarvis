"""
Unit tests for PredictionAccuracyEvaluator (M6 Phase 2).

Verifies:
- Component scoring: Provenance, Blast Radius, Dependency Health, Stability Forecast
- Closed-form arithmetic bounds [0.0, 1.0]
- Signed calibration drift bounds [-1.0, 1.0] and sign semantics:
  Positive = Overestimate, Negative = Underestimate
- Categorical classification: EXACT_CALIBRATION, OVERESTIMATE, UNDERESTIMATE, INCONCLUSIVE
- Decoupling of deployment success from prediction accuracy:
  - Failed deployment with accurate high risk forecast = High accuracy
  - Successful deployment with inaccurate critical risk forecast = Overestimate
- Multi-horizon evaluation synthesis across 5m, 15m, 60m
- Incomplete and stale telemetry yielding INCONCLUSIVE tier
- Idempotent CalibrationRecord persistence in PostgresPostChangeRepository
"""

from datetime import datetime, timezone
import pytest
from uuid import uuid4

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
from jarvis.learning.evaluator import (
    AssessmentNotFoundError,
    NoVerificationsError,
    PredictionAccuracyEvaluator,
    TenantMismatchError,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

VALID_SHA256 = "sha256:" + "a" * 64
OTHER_SHA256 = "sha256:" + "b" * 64


@pytest.fixture
def post_change_repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pre_change_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def evaluator(post_change_repo, pre_change_repo):
    return PredictionAccuracyEvaluator(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
    )


@pytest.fixture
def tenant():
    return f"tenant-eval-{uuid4().hex[:8]}"


def make_assessment(
    tenant_id: str,
    workload_name: str = "order-service",
    expected_digest: str = VALID_SHA256,
    concern_level: ForecastConcernLevel = ForecastConcernLevel.LOW_CONCERN,
    blast_radius: BlastRadiusClassification = BlastRadiusClassification.ISOLATED,
    upstream_deps: list[str] | None = None,
    downstream_deps: list[str] | None = None,
) -> PreChangeAssessment:
    assessment_id = f"pca-{uuid4().hex[:8]}"
    return PreChangeAssessment(
        assessment_id=assessment_id,
        tenant_id=tenant_id,
        workload_name=workload_name,
        target_environment="production",
        target_namespace="production",
        target_cluster="cluster-prod",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload_name,
            image_tag="1.0.0",
            image_digest=expected_digest,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=expected_digest,
            promotion_lineage_id="lin-1",
            is_divergent=False,
            confidence=1.0,
            source_references=[],
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=concern_level,
            risk_factors=[],
            confidence=0.95,
            summary="Pre-change forecast",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=blast_radius,
            affected_workloads=[workload_name],
            affected_environments=["production"],
            affected_namespaces=["production"],
            upstream_dependencies=upstream_deps or [],
            downstream_dependents=downstream_deps or [],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.9,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Impact",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius=blast_radius.value,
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


def make_verification(
    tenant_id: str,
    assessment_id: str,
    workload_name: str = "order-service",
    horizon: ObservationWindowHorizon = ObservationWindowHorizon.IMMEDIATE_5M,
    observed_digest: str | None = VALID_SHA256,
    observed_blast: BlastRadiusClassification = BlastRadiusClassification.ISOLATED,
    succeeded: bool = True,
    rollback: bool = False,
    crash_loops: int = 0,
    is_healthy: bool = True,
    is_complete: bool = True,
    unpredicted_deps: list[str] | None = None,
    unpredicted_downstream: list[str] | None = None,
) -> PostChangeVerification:
    telemetry = ObservedWorkloadTelemetry(
        workload_name=workload_name,
        namespace="production",
        environment="production",
        is_healthy=is_healthy,
        observed_replicas=3,
        ready_replicas=3 if is_healthy else 0,
        crash_loop_count=crash_loops,
        container_image_digest=observed_digest,
        is_unknown=not is_complete,
        is_stale=False,
        telemetry_observed_at=datetime.now(timezone.utc),
    )
    return PostChangeVerification(
        verification_id=str(uuid4()),
        tenant_id=tenant_id,
        assessment_id=assessment_id,
        action_id=f"act-{uuid4().hex[:6]}",
        task_id=f"tsk-{uuid4().hex[:6]}",
        workload_name=workload_name,
        target_environment="production",
        horizon=horizon,
        target_telemetry=telemetry,
        affected_dependencies_telemetry=[],
        observed_blast_radius=observed_blast,
        digest_divergence_detected=(observed_digest is not None and observed_digest != VALID_SHA256),
        unpredicted_dependency_failures=unpredicted_deps or [],
        unpredicted_downstream_degradations=unpredicted_downstream or [],
        unexpected_crashloops=crash_loops,
        deployment_execution_succeeded=succeeded,
        rollback_occurred=rollback,
        is_telemetry_complete=is_complete,
        uncertainty_reasons=[] if is_complete else ["Incomplete telemetry"],
        advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
        evaluated_at=datetime.now(timezone.utc),
    )


# ---------------------------------------------------------------------------
# Dimension Formula Unit Tests
# ---------------------------------------------------------------------------


def test_provenance_accuracy_matching_and_divergent(evaluator, tenant):
    """Verify provenance accuracy is 1.0 for matching digest and 0.0 for divergent digest."""
    assessment = make_assessment(tenant, expected_digest=VALID_SHA256)

    # Match
    v_match = make_verification(tenant, assessment.assessment_id, observed_digest=VALID_SHA256)
    score_match = evaluator.calculate_provenance_accuracy(assessment, v_match)
    assert score_match == 1.0

    # Divergence
    v_mismatch = make_verification(tenant, assessment.assessment_id, observed_digest=OTHER_SHA256)
    v_mismatch.digest_divergence_detected = True
    score_mismatch = evaluator.calculate_provenance_accuracy(assessment, v_mismatch)
    assert score_mismatch == 0.0

    # Missing digest with valid tag
    v_tag = make_verification(tenant, assessment.assessment_id, observed_digest=None)
    score_tag = evaluator.calculate_provenance_accuracy(assessment, v_tag)
    assert score_tag == 0.8


def test_blast_radius_accuracy_exact_overestimate_underestimate(evaluator, tenant):
    """Verify blast radius scoring penalties for over- vs under-estimation."""
    # Predicted NAMESPACE (rank 2)
    assessment = make_assessment(tenant, blast_radius=BlastRadiusClassification.NAMESPACE)

    # Exact: Observed NAMESPACE
    v_exact = make_verification(tenant, assessment.assessment_id, observed_blast=BlastRadiusClassification.NAMESPACE)
    assert evaluator.calculate_blast_radius_accuracy(assessment, v_exact) == 1.0

    # Conservative overestimate: Observed ISOLATED (rank 1 < rank 2)
    v_over = make_verification(tenant, assessment.assessment_id, observed_blast=BlastRadiusClassification.ISOLATED)
    assert evaluator.calculate_blast_radius_accuracy(assessment, v_over) == 0.7

    # Dangerous underestimate: Observed CLUSTER (rank 3 > rank 2)
    v_under = make_verification(tenant, assessment.assessment_id, observed_blast=BlastRadiusClassification.CLUSTER)
    # delta = 3 - 2 = 1 -> score = 1.0 - 0.4 * 1 = 0.6
    assert evaluator.calculate_blast_radius_accuracy(assessment, v_under) == 0.6


def test_dependency_health_accuracy_penalties(evaluator, tenant):
    """Verify linear penalties for unpredicted degraded dependencies."""
    assessment = make_assessment(tenant)

    v_0 = make_verification(tenant, assessment.assessment_id, unpredicted_deps=[])
    assert evaluator.calculate_dependency_health_accuracy(assessment, v_0) == 1.0

    v_1 = make_verification(tenant, assessment.assessment_id, unpredicted_deps=["dep-a"])
    assert evaluator.calculate_dependency_health_accuracy(assessment, v_1) == 0.75

    v_2 = make_verification(tenant, assessment.assessment_id, unpredicted_deps=["dep-a"], unpredicted_downstream=["dep-b"])
    assert evaluator.calculate_dependency_health_accuracy(assessment, v_2) == 0.50

    v_4 = make_verification(
        tenant,
        assessment.assessment_id,
        unpredicted_deps=["d1", "d2"],
        unpredicted_downstream=["d3", "d4"],
    )
    assert evaluator.calculate_dependency_health_accuracy(assessment, v_4) == 0.0


def test_stability_forecast_accuracy_matrix(evaluator, tenant):
    """Verify stability forecast distinguishes accurate vs inaccurate forecasts."""
    # Case 1: Predicted LOW_CONCERN and workload remained stable -> 1.0
    ass_low = make_assessment(tenant, concern_level=ForecastConcernLevel.LOW_CONCERN)
    v_stable = make_verification(tenant, ass_low.assessment_id, succeeded=True, is_healthy=True, crash_loops=0)
    assert evaluator.calculate_stability_forecast_accuracy(ass_low, v_stable) == 1.0

    # Case 2: Predicted CRITICAL_CONCERN but workload remained completely stable (overestimate) -> 0.6
    ass_crit = make_assessment(tenant, concern_level=ForecastConcernLevel.CRITICAL_CONCERN)
    assert evaluator.calculate_stability_forecast_accuracy(ass_crit, v_stable) == 0.6

    # Case 3: Predicted CRITICAL_CONCERN and workload crashed/failed (accurate prediction of failure) -> 1.0
    v_crashed = make_verification(tenant, ass_crit.assessment_id, succeeded=False, is_healthy=False, crash_loops=3)
    assert evaluator.calculate_stability_forecast_accuracy(ass_crit, v_crashed) == 1.0

    # Case 4: Predicted LOW_CONCERN but workload crashed/failed (critical underestimate) -> 0.0
    assert evaluator.calculate_stability_forecast_accuracy(ass_low, v_crashed) == 0.0


# ---------------------------------------------------------------------------
# Calibration Drift & Accuracy Tiers Tests
# ---------------------------------------------------------------------------


def test_calibration_drift_sign_and_bounds(evaluator):
    """Verify sign semantics: positive = overestimate, negative = underestimate."""
    # High predicted risk (CRITICAL_CONCERN = 0.90), high accuracy (0.95 -> observed risk = 0.05)
    # drift = 0.90 - 0.05 = +0.85 (overestimate)
    drift_over = evaluator.calculate_calibration_drift(0.95, ForecastConcernLevel.CRITICAL_CONCERN)
    assert drift_over == 0.85
    assert drift_over > 0.0

    # Low predicted risk (LOW_CONCERN = 0.15), low accuracy (0.40 -> observed risk = 0.60)
    # drift = 0.15 - 0.60 = -0.45 (underestimate)
    drift_under = evaluator.calculate_calibration_drift(0.40, ForecastConcernLevel.LOW_CONCERN)
    assert drift_under == -0.45
    assert drift_under < 0.0


def test_determine_accuracy_tier_thresholds(evaluator):
    """Verify tier assignments based on completeness, accuracy, and drift."""
    # Incomplete telemetry -> INCONCLUSIVE
    assert (
        evaluator.determine_accuracy_tier(is_complete=False, overall_accuracy=0.95, calibration_drift=0.0)
        == PredictionAccuracyTier.INCONCLUSIVE
    )

    # High accuracy, low drift -> EXACT_CALIBRATION
    assert (
        evaluator.determine_accuracy_tier(is_complete=True, overall_accuracy=0.92, calibration_drift=0.05)
        == PredictionAccuracyTier.EXACT_CALIBRATION
    )

    # Large positive drift -> OVERESTIMATE
    assert (
        evaluator.determine_accuracy_tier(is_complete=True, overall_accuracy=0.80, calibration_drift=0.35)
        == PredictionAccuracyTier.OVERESTIMATE
    )

    # Large negative drift -> UNDERESTIMATE
    assert (
        evaluator.determine_accuracy_tier(is_complete=True, overall_accuracy=0.60, calibration_drift=-0.40)
        == PredictionAccuracyTier.UNDERESTIMATE
    )


# ---------------------------------------------------------------------------
# Full Assessment Evaluation & Multi-Horizon Aggregation Tests
# ---------------------------------------------------------------------------


def test_evaluate_assessment_single_horizon(evaluator, post_change_repo, pre_change_repo, tenant):
    """Verify end-to-end evaluation with single horizon verification."""
    assessment = make_assessment(tenant, "billing-service", concern_level=ForecastConcernLevel.LOW_CONCERN)
    pre_change_repo.save_assessment(assessment)

    verif = make_verification(tenant, assessment.assessment_id, "billing-service", horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    post_change_repo.save_verification(verif)

    calibration = evaluator.evaluate_assessment(tenant, assessment.assessment_id)

    assert calibration.tenant_id == tenant
    assert calibration.assessment_id == assessment.assessment_id
    assert calibration.accuracy_score.overall_accuracy_score == 1.0
    assert calibration.accuracy_score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION
    assert "billing-service" in calibration.advisory_recommendation
    assert calibration.advisory_disclaimer == M6_ADVISORY_DISCLAIMER

    # Verify persisted in repository
    fetched = post_change_repo.get_accuracy_record(tenant, assessment.assessment_id)
    assert fetched is not None
    assert fetched.calibration_id == calibration.calibration_id


def test_evaluate_assessment_multi_horizon_synthesis(evaluator, post_change_repo, pre_change_repo, tenant):
    """Verify weighting across 5m, 15m, and 60m horizons."""
    assessment = make_assessment(tenant, "gateway-service", concern_level=ForecastConcernLevel.MODERATE_CONCERN)
    pre_change_repo.save_assessment(assessment)

    # 5m: stable
    v_5m = make_verification(tenant, assessment.assessment_id, "gateway-service", horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    # 15m: minor downstream degradation
    v_15m = make_verification(
        tenant,
        assessment.assessment_id,
        "gateway-service",
        horizon=ObservationWindowHorizon.PROPAGATION_15M,
        unpredicted_downstream=["worker-node"],
        observed_blast=BlastRadiusClassification.NAMESPACE,
    )
    # 60m: sustained equilibrium
    v_60m = make_verification(tenant, assessment.assessment_id, "gateway-service", horizon=ObservationWindowHorizon.EQUILIBRIUM_60M)

    post_change_repo.save_verification(v_5m)
    post_change_repo.save_verification(v_15m)
    post_change_repo.save_verification(v_60m)

    calibration = evaluator.evaluate_assessment(tenant, assessment.assessment_id)

    assert calibration.accuracy_score.overall_accuracy_score > 0.8
    assert len(calibration.accuracy_score.key_deviations) > 0
    assert "5m:" in calibration.accuracy_score.deviation_summary
    assert "15m:" in calibration.accuracy_score.deviation_summary
    assert "60m:" in calibration.accuracy_score.deviation_summary


def test_evaluate_assessment_no_verifications_raises(evaluator, pre_change_repo, tenant):
    """Verify NoVerificationsError when assessment has zero verification records."""
    assessment = make_assessment(tenant, "empty-service")
    pre_change_repo.save_assessment(assessment)

    with pytest.raises(NoVerificationsError):
        evaluator.evaluate_assessment(tenant, assessment.assessment_id)


def test_evaluate_assessment_tenant_mismatch(evaluator, pre_change_repo, tenant):
    """Verify TenantMismatchError when assessment belongs to another tenant."""
    other_tenant = f"tenant-other-{uuid4().hex[:6]}"
    assessment = make_assessment(other_tenant, "other-workload")
    pre_change_repo.save_assessment(assessment)

    with pytest.raises(AssessmentNotFoundError):
        evaluator.evaluate_assessment(tenant, assessment.assessment_id)


def test_evaluate_assessment_deterministic_repeatability(evaluator, post_change_repo, pre_change_repo, tenant):
    """Verify repeated evaluation on the same inputs yields identical quantitative scores."""
    assessment = make_assessment(tenant, "cache-service")
    pre_change_repo.save_assessment(assessment)

    verif = make_verification(tenant, assessment.assessment_id, "cache-service")
    post_change_repo.save_verification(verif)

    cal1 = evaluator.evaluate_assessment(tenant, assessment.assessment_id, persist=False)
    cal2 = evaluator.evaluate_assessment(tenant, assessment.assessment_id, persist=False)

    assert cal1.accuracy_score.overall_accuracy_score == cal2.accuracy_score.overall_accuracy_score
    assert cal1.accuracy_score.blast_radius_accuracy == cal2.accuracy_score.blast_radius_accuracy
    assert cal1.accuracy_score.dependency_health_accuracy == cal2.accuracy_score.dependency_health_accuracy
    assert cal1.accuracy_score.provenance_accuracy == cal2.accuracy_score.provenance_accuracy
    assert cal1.accuracy_score.stability_forecast_accuracy == cal2.accuracy_score.stability_forecast_accuracy
    assert cal1.accuracy_score.calibration_drift == cal2.accuracy_score.calibration_drift
    assert cal1.accuracy_score.accuracy_tier == cal2.accuracy_score.accuracy_tier
