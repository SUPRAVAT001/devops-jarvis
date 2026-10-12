"""
M6 Phase 2 Correctness Audit Regression Test Suite.

Exhaustively verifies:
1. Audit A: Calibration Drift Mathematics
   - Accurate prediction of successful deployment (EXACT_CALIBRATION)
   - Accurate prediction of failed deployment (EXACT_CALIBRATION, not false OVERESTIMATE)
   - Successful deployment with unexpected degradation (UNDERESTIMATE)
   - Failed deployment with accurately predicted instability (EXACT_CALIBRATION)
   - Risk overestimation with nominal rollout (OVERESTIMATE)
   - Risk underestimation with cluster failure (UNDERESTIMATE)
   - Missing or stale evidence (INCONCLUSIVE)
2. Audit B & C: UNKNOWN != SAFE, STALE != FRESH, Component Scoring Invariants
   - Missing image digest is not a 1.0 verified match
   - Unknown dependency health does not become 1.0 healthy
   - Telemetry incompleteness sets is_complete=False and forces INCONCLUSIVE
3. Audit D: Multi-Horizon Aggregation & Safety
   - All 3 horizons (FULL_MULTI_HORIZON)
   - Partial horizons (PROVISIONAL)
   - Incomplete horizon causes aggregate INCONCLUSIVE
   - Conflicting observations across temporal horizons
   - Repeated evaluations are idempotent
4. Audit E: Collector Correctness
   - Source timestamp preservation
   - Incomplete dependency marks is_telemetry_complete=False
5. Audit F: Strict Tenant Isolation
"""

from datetime import datetime, timedelta, timezone
import pytest
from uuid import uuid4

from jarvis.domain.graph import BlastRadiusClassification
from jarvis.domain.learning import (
    M6_ADVISORY_DISCLAIMER,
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
from jarvis.learning.collector import PostChangeTelemetryCollector
from jarvis.learning.evaluator import (
    AssessmentNotFoundError,
    PredictionAccuracyEvaluator,
    TenantMismatchError,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository

VALID_SHA256 = "sha256:" + "c" * 64
OTHER_SHA256 = "sha256:" + "d" * 64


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
    return f"tenant-audit-{uuid4().hex[:8]}"


def make_assessment(
    tenant_id: str,
    workload_name: str = "payment-service",
    expected_digest: str | None = VALID_SHA256,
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
            image_tag="2.1.0",
            image_digest=expected_digest,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED if expected_digest else ProvenanceTier.UNVERIFIED,
            upstream_environment="staging",
            upstream_digest=expected_digest,
            promotion_lineage_id="lin-audit",
            is_divergent=False,
            confidence=1.0 if expected_digest else 0.5,
            source_references=[],
            verification_notes="Audit verified",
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
            provenance_verified=bool(expected_digest),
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
    workload_name: str = "payment-service",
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
    target_telemetry_unknown: bool = False,
    target_telemetry_stale: bool = False,
    affected_deps_telemetry: list[ObservedWorkloadTelemetry] | None = None,
) -> PostChangeVerification:
    telemetry = ObservedWorkloadTelemetry(
        workload_name=workload_name,
        namespace="production",
        environment="production",
        is_healthy=is_healthy and not target_telemetry_unknown,
        observed_replicas=3,
        ready_replicas=3 if is_healthy and not target_telemetry_unknown else 0,
        crash_loop_count=crash_loops,
        container_image_digest=observed_digest,
        is_unknown=target_telemetry_unknown,
        is_stale=target_telemetry_stale,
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
        affected_dependencies_telemetry=affected_deps_telemetry or [],
        observed_blast_radius=observed_blast,
        digest_divergence_detected=(observed_digest is not None and observed_digest != VALID_SHA256),
        unpredicted_dependency_failures=unpredicted_deps or [],
        unpredicted_downstream_degradations=unpredicted_downstream or [],
        unexpected_crashloops=crash_loops,
        deployment_execution_succeeded=succeeded,
        rollback_occurred=rollback,
        is_telemetry_complete=is_complete and not target_telemetry_unknown and not target_telemetry_stale,
        uncertainty_reasons=[] if is_complete else ["Incomplete telemetry"],
        advisory_disclaimer=M6_ADVISORY_DISCLAIMER,
        evaluated_at=datetime.now(timezone.utc),
    )


# ===========================================================================
# AUDIT A: CALIBRATION DRIFT MATHEMATICS & DIRECTIONAL SANITY
# ===========================================================================


def test_audit_a_1_accurate_prediction_successful_deployment(evaluator, tenant):
    """Scenario 1: Accurate prediction of low risk, deployment succeeds nominally."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.LOW_CONCERN)
    verif = make_verification(tenant, assessment.assessment_id, succeeded=True, is_healthy=True, crash_loops=0)

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.overall_accuracy_score == 1.0
    assert abs(score.calibration_drift) <= 0.25
    assert score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION


def test_audit_a_2_accurate_prediction_unsuccessful_deployment(evaluator, tenant):
    """
    Scenario 2: Accurate prediction of critical risk, deployment fails/rolls back.
    CRITICAL DEFECT REGRESSION TEST:
    Under the old formula, high accuracy (1.0) caused drift = 0.90 - 0 = +0.90 (OVERESTIMATE).
    Under the corrected formula, observed risk is high (0.85), so drift is balanced (+0.05)
    and tier is correctly classified as EXACT_CALIBRATION.
    """
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.CRITICAL_CONCERN)
    verif = make_verification(
        tenant,
        assessment.assessment_id,
        succeeded=False,
        is_healthy=False,
        rollback=True,
        crash_loops=4,
    )

    score = evaluator.evaluate_verification(verif, assessment)
    # The pre-change forecast predicted critical concern and it failed -> forecast was accurate!
    assert score.stability_forecast_accuracy == 1.0
    assert score.overall_accuracy_score == 1.0
    # Calibration drift must NOT classify this accurate failure forecast as an overestimate
    assert score.calibration_drift != 0.90
    assert abs(score.calibration_drift) <= 0.25
    assert score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION


def test_audit_a_3_successful_deployment_unexpected_degradation(evaluator, tenant):
    """Scenario 3: Change succeeded on target, but caused unpredicted downstream degradations."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.LOW_CONCERN)
    verif = make_verification(
        tenant,
        assessment.assessment_id,
        succeeded=True,
        is_healthy=True,
        observed_blast=BlastRadiusClassification.NAMESPACE,
        unpredicted_downstream=["service-a", "service-b"],
    )

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.calibration_drift <= -0.20
    assert score.accuracy_tier == PredictionAccuracyTier.UNDERESTIMATE


def test_audit_a_4_failed_deployment_predicted_instability(evaluator, tenant):
    """Scenario 4: Elevated concern predicted, crashloops occurred as expected."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.ELEVATED_CONCERN)
    verif = make_verification(
        tenant,
        assessment.assessment_id,
        succeeded=False,
        is_healthy=False,
        crash_loops=2,
    )

    score = evaluator.evaluate_verification(verif, assessment)
    assert abs(score.calibration_drift) <= 0.25
    assert score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION


def test_audit_a_5_risk_overestimation_high_component_accuracy(evaluator, tenant):
    """Scenario 5: Predicted critical risk, but deployment executed smoothly with zero impact."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.CRITICAL_CONCERN)
    verif = make_verification(tenant, assessment.assessment_id, succeeded=True, is_healthy=True, crash_loops=0)

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.calibration_drift > 0.25
    assert score.accuracy_tier == PredictionAccuracyTier.OVERESTIMATE


def test_audit_a_6_risk_underestimation_critical_failure(evaluator, tenant):
    """Scenario 6: Predicted low concern, but deployment suffered cluster-wide rollback."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.LOW_CONCERN)
    verif = make_verification(
        tenant,
        assessment.assessment_id,
        succeeded=False,
        rollback=True,
        crash_loops=5,
        observed_blast=BlastRadiusClassification.CLUSTER,
    )

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.calibration_drift < -0.25
    assert score.accuracy_tier == PredictionAccuracyTier.UNDERESTIMATE


def test_audit_a_7_missing_or_stale_evidence(evaluator, tenant):
    """Scenario 7: Incomplete or stale telemetry yields INCONCLUSIVE."""
    assessment = make_assessment(tenant)
    verif = make_verification(tenant, assessment.assessment_id, is_complete=False)

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.accuracy_tier == PredictionAccuracyTier.INCONCLUSIVE


# ===========================================================================
# AUDIT B & C: UNKNOWN != SAFE & STALE != FRESH INVARIANTS
# ===========================================================================


def test_audit_b_missing_digest_is_not_verified_provenance_match(evaluator, tenant):
    """Missing image digest must not be treated as a 1.0 verified match."""
    assessment = make_assessment(tenant, expected_digest=VALID_SHA256)
    verif = make_verification(tenant, assessment.assessment_id, observed_digest=None)

    prov_score = evaluator.calculate_provenance_accuracy(assessment, verif)
    assert prov_score != 1.0
    assert prov_score == 0.8  # Unverified tag fallback, not 1.0 digest verified


def test_audit_b_unknown_telemetry_does_not_manufacture_evidence(evaluator, tenant):
    """When target telemetry is unknown, component scores must reflect inconclusive baseline (0.5)."""
    assessment = make_assessment(tenant, concern_level=ForecastConcernLevel.CRITICAL_CONCERN)
    verif = make_verification(
        tenant,
        assessment.assessment_id,
        target_telemetry_unknown=True,
        is_healthy=False,
        succeeded=False,
    )

    # In previous code, unreached K8s API made is_stable=False, which credited CRITICAL concern with 1.0!
    stab_score = evaluator.calculate_stability_forecast_accuracy(assessment, verif)
    assert stab_score == 0.5  # Neutral unobserved baseline, NOT 1.0!

    prov_score = evaluator.calculate_provenance_accuracy(assessment, verif)
    assert prov_score == 0.5

    blast_score = evaluator.calculate_blast_radius_accuracy(assessment, verif)
    assert blast_score == 0.5


def test_audit_c_unknown_dependencies_penalize_and_mark_incomplete(evaluator, post_change_repo, pre_change_repo, tenant):
    """Unknown dependency telemetry must set is_complete=False and prevent 1.0 match."""
    assessment = make_assessment(
        tenant,
        "web-app",
        upstream_deps=["db-service"],
        downstream_deps=["audit-logger"],
    )
    pre_change_repo.save_assessment(assessment)

    def checker(w_name, ns):
        if w_name == "web-app":
            return {"exists": True, "healthy": True, "spec_replicas": 2, "ready_replicas": 2, "container_image_digest": VALID_SHA256}
        elif w_name == "db-service":
            # Dependency is unknown!
            return {"exists": False, "is_unknown": True}
        return {"exists": True, "healthy": True, "spec_replicas": 1, "ready_replicas": 1}

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=checker,
    )

    verif = collector.collect(tenant, assessment.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    assert verif.is_telemetry_complete is False
    assert any("db-service" in r for r in verif.uncertainty_reasons)

    score = evaluator.evaluate_verification(verif, assessment)
    assert score.accuracy_tier == PredictionAccuracyTier.INCONCLUSIVE
    assert score.dependency_health_accuracy < 1.0


# ===========================================================================
# AUDIT D: MULTI-HORIZON AGGREGATION & PROVISIONAL BEHAVIOR
# ===========================================================================


def test_audit_d_all_three_horizons_full_evaluation(evaluator, post_change_repo, pre_change_repo, tenant):
    """When all 3 horizons are available and complete, evaluation is labeled FULL_MULTI_HORIZON."""
    assessment = make_assessment(tenant, "svc-all-horizons")
    pre_change_repo.save_assessment(assessment)

    v5 = make_verification(tenant, assessment.assessment_id, "svc-all-horizons", horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    v15 = make_verification(tenant, assessment.assessment_id, "svc-all-horizons", horizon=ObservationWindowHorizon.PROPAGATION_15M)
    v60 = make_verification(tenant, assessment.assessment_id, "svc-all-horizons", horizon=ObservationWindowHorizon.EQUILIBRIUM_60M)

    post_change_repo.save_verification(v5)
    post_change_repo.save_verification(v15)
    post_change_repo.save_verification(v60)

    cal = evaluator.evaluate_assessment(tenant, assessment.assessment_id)
    assert "FULL_MULTI_HORIZON" in cal.accuracy_score.deviation_summary
    assert cal.accuracy_score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION


def test_audit_d_partial_horizons_labeled_provisional(evaluator, post_change_repo, pre_change_repo, tenant):
    """When only 5m and 15m horizons are available, evaluation is labeled PROVISIONAL."""
    assessment = make_assessment(tenant, "svc-provisional")
    pre_change_repo.save_assessment(assessment)

    v5 = make_verification(tenant, assessment.assessment_id, "svc-provisional", horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    v15 = make_verification(tenant, assessment.assessment_id, "svc-provisional", horizon=ObservationWindowHorizon.PROPAGATION_15M)

    post_change_repo.save_verification(v5)
    post_change_repo.save_verification(v15)

    cal = evaluator.evaluate_assessment(tenant, assessment.assessment_id)
    assert "PROVISIONAL" in cal.accuracy_score.deviation_summary
    assert "Provisional" in cal.advisory_recommendation


def test_audit_d_one_horizon_incomplete_forces_inconclusive(evaluator, post_change_repo, pre_change_repo, tenant):
    """If one horizon has incomplete telemetry, multi-horizon calibration tier is INCONCLUSIVE."""
    assessment = make_assessment(tenant, "svc-partial-incomplete")
    pre_change_repo.save_assessment(assessment)

    v5 = make_verification(tenant, assessment.assessment_id, "svc-partial-incomplete", horizon=ObservationWindowHorizon.IMMEDIATE_5M, is_complete=True)
    v15 = make_verification(tenant, assessment.assessment_id, "svc-partial-incomplete", horizon=ObservationWindowHorizon.PROPAGATION_15M, is_complete=False)

    post_change_repo.save_verification(v5)
    post_change_repo.save_verification(v15)

    cal = evaluator.evaluate_assessment(tenant, assessment.assessment_id)
    assert cal.accuracy_score.accuracy_tier == PredictionAccuracyTier.INCONCLUSIVE


def test_audit_d_conflicting_observations_delayed_degradation(evaluator, post_change_repo, pre_change_repo, tenant):
    """
    Temporal conflict: 5m is healthy, but 60m suffers crashloops.
    Sustained equilibrium (60m, weight 0.50) must capture degradation and trigger UNDERESTIMATE.
    """
    assessment = make_assessment(tenant, "svc-delayed-crash", concern_level=ForecastConcernLevel.LOW_CONCERN)
    pre_change_repo.save_assessment(assessment)

    v5 = make_verification(tenant, assessment.assessment_id, "svc-delayed-crash", horizon=ObservationWindowHorizon.IMMEDIATE_5M, is_healthy=True, crash_loops=0)
    v15 = make_verification(tenant, assessment.assessment_id, "svc-delayed-crash", horizon=ObservationWindowHorizon.PROPAGATION_15M, is_healthy=True, crash_loops=0)
    v60 = make_verification(tenant, assessment.assessment_id, "svc-delayed-crash", horizon=ObservationWindowHorizon.EQUILIBRIUM_60M, is_healthy=False, succeeded=False, crash_loops=4)

    post_change_repo.save_verification(v5)
    post_change_repo.save_verification(v15)
    post_change_repo.save_verification(v60)

    cal = evaluator.evaluate_assessment(tenant, assessment.assessment_id)
    assert cal.accuracy_score.calibration_drift < -0.20
    assert cal.accuracy_score.accuracy_tier == PredictionAccuracyTier.UNDERESTIMATE


# ===========================================================================
# AUDIT E: COLLECTOR SOURCE TIMESTAMP PRESERVATION
# ===========================================================================


def test_audit_e_source_timestamp_preserved(post_change_repo, pre_change_repo, tenant):
    """Collector must preserve source telemetry_observed_at timestamp from provider."""
    assessment = make_assessment(tenant, "svc-ts-check")
    pre_change_repo.save_assessment(assessment)

    source_ts = datetime.now(timezone.utc) - timedelta(minutes=3)

    def ts_checker(w_name, ns):
        return {
            "exists": True,
            "healthy": True,
            "spec_replicas": 2,
            "ready_replicas": 2,
            "container_image_digest": VALID_SHA256,
            "telemetry_observed_at": source_ts,
        }

    collector = PostChangeTelemetryCollector(
        post_change_repo=post_change_repo,
        pre_change_repo=pre_change_repo,
        workload_checker=ts_checker,
    )

    verif = collector.collect(tenant, assessment.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    assert verif.target_telemetry.telemetry_observed_at == source_ts


# ===========================================================================
# AUDIT F: PERSISTENCE & TENANT ISOLATION
# ===========================================================================


def test_audit_f_cross_tenant_evaluator_rejection(evaluator, pre_change_repo, tenant):
    """Cross-tenant evaluation must be rejected with AssessmentNotFoundError."""
    other_tenant = f"tenant-other-{uuid4().hex[:8]}"
    assessment = make_assessment(other_tenant, "secret-workload")
    pre_change_repo.save_assessment(assessment)

    with pytest.raises(AssessmentNotFoundError):
        evaluator.evaluate_assessment(tenant_id=tenant, assessment_id=assessment.assessment_id)


def test_audit_f_repeated_evaluation_idempotent(evaluator, post_change_repo, pre_change_repo, tenant):
    """Repeated evaluation updates the same assessment record without uncontrolled duplicates."""
    assessment = make_assessment(tenant, "idempotent-workload")
    pre_change_repo.save_assessment(assessment)

    v5 = make_verification(tenant, assessment.assessment_id, "idempotent-workload")
    post_change_repo.save_verification(v5)

    cal1 = evaluator.evaluate_assessment(tenant, assessment.assessment_id, persist=True)
    cal2 = evaluator.evaluate_assessment(tenant, assessment.assessment_id, persist=True)

    records = post_change_repo.list_accuracy_records(tenant, workload_name="idempotent-workload")
    assert len(records) == 1
    assert records[0].assessment_id == assessment.assessment_id
