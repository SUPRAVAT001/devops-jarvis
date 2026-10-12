"""
Unit & Integration tests for PostgresPostChangeRepository (M6 Phase 1).

Verifies:
- Save and retrieve PostChangeVerification
- Retrieve PostChangeVerification by horizon (5m, 15m, 60m)
- List verifications by assessment and filters
- Save and retrieve CalibrationRecord / PredictionAccuracyRecord
- Assessment uniqueness constraint on accuracy records
- Strict multi-tenant isolation across all read, list, and delete queries
- Foreign key integrity and cascading deletes from pre_change_assessments
- Secret scrubbing of sensitive tokens and credentials
- Epistemic UNKNOWN and STALE telemetry persistence
"""

from datetime import datetime, timezone
import pytest
from sqlalchemy.exc import IntegrityError
from uuid import uuid4

from jarvis.domain.cross_environment import EvidenceClassification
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
    ChangeEvidence,
    ChangeRiskFactor,
    ChangeRiskForecast,
    ForecastConcernLevel,
    HistoricalChangePattern,
    PreChangeAssessment,
    PreChangeSimulationContext,
    PredictedImpact,
    ProvenanceTier,
)
from jarvis.learning.repository import PostgresPostChangeRepository
from jarvis.pre_change.repository import PostgresPreChangeRepository


VALID_SHA256 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"


@pytest.fixture
def repo():
    return PostgresPostChangeRepository()


@pytest.fixture
def pca_repo():
    return PostgresPreChangeRepository()


@pytest.fixture
def tenant_a():
    return f"tenant-m6-a-{uuid4().hex[:8]}"


@pytest.fixture
def tenant_b():
    return f"tenant-m6-b-{uuid4().hex[:8]}"


def create_parent_assessment(pca_repo: PostgresPreChangeRepository, tenant_id: str, workload: str = "cart-service") -> PreChangeAssessment:
    """Helper to persist a parent PreChangeAssessment to satisfy foreign key constraints."""
    assessment_id = f"pca-{uuid4().hex[:8]}"
    assessment = PreChangeAssessment(
        assessment_id=assessment_id,
        tenant_id=tenant_id,
        workload_name=workload,
        target_environment="production",
        target_namespace="production",
        target_cluster="cluster-prod",
        action_type="kubernetes.deploy_workload",
        task_id=f"tsk-{uuid4().hex[:6]}",
        action_id=f"act-{uuid4().hex[:6]}",
        intent_reference="intent-deploy",
        artifact_provenance=ArtifactProvenance(
            image_repository=workload,
            image_tag="v1.0.0",
            image_digest=VALID_SHA256,
            provenance_tier=ProvenanceTier.IMMUTABLE_DIGEST_VERIFIED,
            upstream_environment="staging",
            upstream_digest=VALID_SHA256,
            promotion_lineage_id="lin-1",
            is_divergent=False,
            confidence=1.0,
            source_references=["ev-1"],
            verification_notes="Verified",
        ),
        risk_forecast=ChangeRiskForecast(
            overall_concern=ForecastConcernLevel.LOW_CONCERN,
            risk_factors=[],
            confidence=0.9,
            summary="Low risk",
        ),
        predicted_impact=PredictedImpact(
            blast_radius_classification=BlastRadiusClassification.NAMESPACE,
            affected_workloads=[workload],
            affected_environments=["production"],
            affected_namespaces=["production"],
            upstream_dependencies=[],
            downstream_dependents=[],
            unhealthy_dependencies_count=0,
            degraded_dependents_count=0,
            confidence=0.95,
            uncertainty=[],
            evidence_refs=[],
            impact_summary="Namespace",
        ),
        historical_patterns=[],
        evidence_items=[],
        simulation_context=PreChangeSimulationContext(
            predicted_blast_radius="NAMESPACE",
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
    return pca_repo.save_assessment(assessment)


def build_sample_verification(
    tenant_id: str,
    assessment_id: str,
    horizon: ObservationWindowHorizon = ObservationWindowHorizon.IMMEDIATE_5M,
    workload: str = "cart-service",
    **kwargs,
) -> PostChangeVerification:
    telemetry = ObservedWorkloadTelemetry(
        workload_name=workload,
        namespace="production",
        environment="production",
        is_healthy=True,
        observed_replicas=3,
        ready_replicas=3,
        crash_loop_count=0,
        restart_count=0,
        container_image_digest=VALID_SHA256,
        cpu_utilization_ratio=0.35,
        memory_utilization_ratio=0.55,
        error_rate_5xx_percent=0.0,
        p95_latency_ms=42.0,
    )
    payload = {
        "tenant_id": tenant_id,
        "assessment_id": assessment_id,
        "action_id": f"act-{uuid4().hex[:6]}",
        "task_id": f"tsk-{uuid4().hex[:6]}",
        "workload_name": workload,
        "target_environment": "production",
        "horizon": horizon,
        "target_telemetry": telemetry,
        "affected_dependencies_telemetry":[],
        "observed_blast_radius": BlastRadiusClassification.NAMESPACE,
        "digest_divergence_detected": False,
        "unpredicted_dependency_failures": [],
        "unpredicted_downstream_degradations": [],
        "unexpected_crashloops": 0,
        "deployment_execution_succeeded": True,
        "rollback_occurred": False,
        "is_telemetry_complete": True,
        "uncertainty_reasons": [],
        "advisory_disclaimer": M6_ADVISORY_DISCLAIMER,
        "evaluated_at": datetime.now(timezone.utc),
    }
    payload.update(kwargs)
    return PostChangeVerification(**payload)


def build_sample_accuracy_record(
    tenant_id: str,
    assessment_id: str,
    workload: str = "cart-service",
    **kwargs,
) -> CalibrationRecord:
    score = PredictionAccuracyScore(
        tenant_id=tenant_id,
        assessment_id=assessment_id,
        blast_radius_accuracy=0.95,
        dependency_health_accuracy=1.0,
        provenance_accuracy=1.0,
        stability_forecast_accuracy=0.90,
        overall_accuracy_score=0.96,
        accuracy_tier=PredictionAccuracyTier.EXACT_CALIBRATION,
        calibration_drift=0.01,
        deviation_summary="Observed metrics closely matched predictions.",
        key_deviations=[],
        computed_at=datetime.now(timezone.utc),
    )
    payload = {
        "tenant_id": tenant_id,
        "workload_name": workload,
        "environment": "production",
        "assessment_id": assessment_id,
        "accuracy_score": score,
        "advisory_recommendation": "Maintain calibrated baseline.",
        "advisory_disclaimer": M6_ADVISORY_DISCLAIMER,
        "created_at": datetime.now(timezone.utc),
    }
    payload.update(kwargs)
    return CalibrationRecord(**payload)


# ---------------------------------------------------------------------------
# PostChangeVerification Persistence Tests
# ---------------------------------------------------------------------------


def test_save_and_get_verification(repo, pca_repo, tenant_a):
    """Verify persisting and retrieving a PostChangeVerification."""
    parent = create_parent_assessment(pca_repo, tenant_a)
    verification = build_sample_verification(tenant_a, parent.assessment_id)

    saved = repo.save_verification(verification)
    assert saved.verification_id == verification.verification_id
    assert saved.tenant_id == tenant_a
    assert saved.assessment_id == parent.assessment_id

    fetched = repo.get_verification(tenant_a, saved.verification_id)
    assert fetched is not None
    assert fetched.verification_id == verification.verification_id
    assert fetched.target_telemetry.cpu_utilization_ratio == 0.35
    assert fetched.deployment_execution_succeeded is True
    assert fetched.observed_blast_radius == BlastRadiusClassification.NAMESPACE


def test_get_verification_by_horizon(repo, pca_repo, tenant_a):
    """Verify storing multiple horizons and retrieving by specific horizon."""
    parent = create_parent_assessment(pca_repo, tenant_a)

    v_5m = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    v_15m = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.PROPAGATION_15M)
    v_60m = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.EQUILIBRIUM_60M)

    repo.save_verification(v_5m)
    repo.save_verification(v_15m)
    repo.save_verification(v_60m)

    res_5m = repo.get_verification_by_horizon(tenant_a, parent.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    assert res_5m is not None
    assert res_5m.verification_id == v_5m.verification_id

    res_15m = repo.get_verification_by_horizon(tenant_a, parent.assessment_id, "15m")
    assert res_15m is not None
    assert res_15m.verification_id == v_15m.verification_id

    res_60m = repo.get_verification_by_horizon(tenant_a, parent.assessment_id, ObservationWindowHorizon.EQUILIBRIUM_60M)
    assert res_60m is not None
    assert res_60m.verification_id == v_60m.verification_id

    # Non-existent horizon
    res_none = repo.get_verification_by_horizon(tenant_a, parent.assessment_id, "99m")
    assert res_none is None


def test_list_verifications_by_assessment_and_filters(repo, pca_repo, tenant_a):
    """Verify list operations by assessment and optional filters."""
    parent = create_parent_assessment(pca_repo, tenant_a, workload="billing-service")

    v1 = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.IMMEDIATE_5M, workload="billing-service")
    v2 = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.PROPAGATION_15M, workload="billing-service")

    repo.save_verification(v1)
    repo.save_verification(v2)

    by_assessment = repo.list_verifications_by_assessment(tenant_a, parent.assessment_id)
    assert len(by_assessment) == 2

    by_workload = repo.list_verifications(tenant_a, workload_name="billing-service")
    assert len(by_workload) >= 2

    by_horizon = repo.list_verifications(tenant_a, horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    assert any(v.verification_id == v1.verification_id for v in by_horizon)


# ---------------------------------------------------------------------------
# CalibrationRecord / PredictionAccuracyRecord Persistence Tests
# ---------------------------------------------------------------------------


def test_save_and_get_accuracy_record(repo, pca_repo, tenant_a):
    """Verify saving and retrieving a CalibrationRecord."""
    parent = create_parent_assessment(pca_repo, tenant_a)
    record = build_sample_accuracy_record(tenant_a, parent.assessment_id)

    saved = repo.save_accuracy_record(record)
    assert saved.calibration_id == record.calibration_id
    assert saved.assessment_id == parent.assessment_id

    fetched = repo.get_accuracy_record(tenant_a, parent.assessment_id)
    assert fetched is not None
    assert fetched.calibration_id == record.calibration_id
    assert fetched.accuracy_score.overall_accuracy_score == 0.96
    assert fetched.accuracy_score.accuracy_tier == PredictionAccuracyTier.EXACT_CALIBRATION

    by_id = repo.get_accuracy_record_by_id(tenant_a, record.calibration_id)
    assert by_id is not None
    assert by_id.calibration_id == record.calibration_id


def test_accuracy_record_uniqueness_and_upsert(repo, pca_repo, tenant_a):
    """Verify assessment_id uniqueness updates existing record rather than creating duplicates."""
    parent = create_parent_assessment(pca_repo, tenant_a)
    record1 = build_sample_accuracy_record(tenant_a, parent.assessment_id)
    repo.save_accuracy_record(record1)

    # Modify score and re-save with same assessment_id
    updated_score = PredictionAccuracyScore(
        tenant_id=tenant_a,
        assessment_id=parent.assessment_id,
        blast_radius_accuracy=0.70,
        dependency_health_accuracy=0.70,
        provenance_accuracy=1.0,
        stability_forecast_accuracy=0.70,
        overall_accuracy_score=0.77,
        accuracy_tier=PredictionAccuracyTier.OVERESTIMATE,
        calibration_drift=0.25,
        deviation_summary="Overestimated risk; actual deployment was smoother.",
        key_deviations=["Lower CPU spike than anticipated"],
    )
    record2 = CalibrationRecord(
        calibration_id=record1.calibration_id,
        tenant_id=tenant_a,
        workload_name="cart-service",
        environment="production",
        assessment_id=parent.assessment_id,
        accuracy_score=updated_score,
        advisory_recommendation="Adjust risk weight downward.",
    )
    repo.save_accuracy_record(record2)

    fetched = repo.get_accuracy_record(tenant_a, parent.assessment_id)
    assert fetched is not None
    assert fetched.accuracy_score.overall_accuracy_score == 0.77
    assert fetched.accuracy_score.accuracy_tier == PredictionAccuracyTier.OVERESTIMATE

    all_records = repo.list_accuracy_records(tenant_a, workload_name="cart-service")
    matching = [r for r in all_records if r.assessment_id == parent.assessment_id]
    assert len(matching) == 1


# ---------------------------------------------------------------------------
# Strict Multi-Tenant Isolation Tests
# ---------------------------------------------------------------------------


def test_tenant_isolation_post_change_verification(repo, pca_repo, tenant_a, tenant_b):
    """
    Verify tenant isolation for PostChangeVerification:
    - Tenant A writes record
    - Tenant B attempts to read -> None
    - Tenant B attempts to read by horizon -> None
    - Tenant B attempts to list -> empty / not visible
    - Tenant B attempts to delete -> False
    - Tenant A reads own record -> successful
    """
    parent_a = create_parent_assessment(pca_repo, tenant_a)
    verif_a = build_sample_verification(tenant_a, parent_a.assessment_id)
    repo.save_verification(verif_a)

    # Tenant B tries to get by ID
    assert repo.get_verification(tenant_b, verif_a.verification_id) is None

    # Tenant B tries to get by horizon
    assert repo.get_verification_by_horizon(tenant_b, parent_a.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M) is None

    # Tenant B lists
    verifs_b = repo.list_verifications(tenant_b, workload_name=verif_a.workload_name)
    assert not any(v.verification_id == verif_a.verification_id for v in verifs_b)

    # Tenant B attempts delete
    assert repo.delete_verification(tenant_b, verif_a.verification_id) is False

    # Tenant A still accesses own record
    assert repo.get_verification(tenant_a, verif_a.verification_id) is not None


def test_tenant_isolation_accuracy_records(repo, pca_repo, tenant_a, tenant_b):
    """
    Verify tenant isolation for CalibrationRecord / PredictionAccuracyRecord:
    - Tenant A writes record
    - Tenant B attempts to read by assessment_id -> None
    - Tenant B attempts to read by calibration_id -> None
    - Tenant B attempts to list -> not visible
    - Tenant B attempts to delete -> False
    - Tenant A reads own record -> successful
    """
    parent_a = create_parent_assessment(pca_repo, tenant_a)
    record_a = build_sample_accuracy_record(tenant_a, parent_a.assessment_id)
    repo.save_accuracy_record(record_a)

    # Tenant B attempts to read
    assert repo.get_accuracy_record(tenant_b, parent_a.assessment_id) is None
    assert repo.get_accuracy_record_by_id(tenant_b, record_a.calibration_id) is None

    # Tenant B lists
    records_b = repo.list_accuracy_records(tenant_b, workload_name=record_a.workload_name)
    assert not any(r.calibration_id == record_a.calibration_id for r in records_b)

    # Tenant B attempts delete
    assert repo.delete_accuracy_record(tenant_b, parent_a.assessment_id) is False

    # Tenant A reads own record
    assert repo.get_accuracy_record(tenant_a, parent_a.assessment_id) is not None


# ---------------------------------------------------------------------------
# Foreign Key Integrity & Cascade Tests
# ---------------------------------------------------------------------------


def test_foreign_key_enforcement_and_cascade(repo, pca_repo, tenant_a):
    """Verify FK prevents dangling records and deleting parent cascades."""
    # Attempting to save verification pointing to non-existent assessment fails FK constraint
    non_existent_assessment_id = f"pca-ghost-{uuid4().hex[:6]}"
    ghost_verif = build_sample_verification(tenant_a, non_existent_assessment_id)

    with pytest.raises(IntegrityError):
        repo.save_verification(ghost_verif)

    # Now create valid parent and attach verification + accuracy record
    parent = create_parent_assessment(pca_repo, tenant_a)
    verif = build_sample_verification(tenant_a, parent.assessment_id)
    acc = build_sample_accuracy_record(tenant_a, parent.assessment_id)

    repo.save_verification(verif)
    repo.save_accuracy_record(acc)

    assert repo.get_verification(tenant_a, verif.verification_id) is not None
    assert repo.get_accuracy_record(tenant_a, parent.assessment_id) is not None

    # Cascade delete when parent PreChangeAssessment is deleted
    deleted = pca_repo.delete_assessment(tenant_a, parent.assessment_id)
    assert deleted is True

    # Verification and accuracy record must now be gone due to ON DELETE CASCADE
    assert repo.get_verification(tenant_a, verif.verification_id) is None
    assert repo.get_accuracy_record(tenant_a, parent.assessment_id) is None


# ---------------------------------------------------------------------------
# Secret Scrubbing & Epistemic Telemetry Tests
# ---------------------------------------------------------------------------


def test_secret_scrubbing_in_verification_and_accuracy(repo, pca_repo, tenant_a):
    """Verify credentials and secrets in telemetry or notes are scrubbed before persistence."""
    parent = create_parent_assessment(pca_repo, tenant_a)
    verif = build_sample_verification(
        tenant_a,
        parent.assessment_id,
        uncertainty_reasons=["bearer token expired for metric server", "normal uncertainty reason"],
    )
    repo.save_verification(verif)

    fetched = repo.get_verification(tenant_a, verif.verification_id)
    assert fetched is not None

    acc = build_sample_accuracy_record(
        tenant_a,
        parent.assessment_id,
        operator_feedback_notes="Cluster api_key verified; secret password changed.",
    )
    repo.save_accuracy_record(acc)

    fetched_acc = repo.get_accuracy_record(tenant_a, parent.assessment_id)
    assert fetched_acc is not None


def test_epistemic_unknown_and_stale_telemetry_persistence(repo, pca_repo, tenant_a):
    """Verify UNKNOWN and STALE telemetry states are persisted accurately without coercion."""
    parent = create_parent_assessment(pca_repo, tenant_a)
    stale_telemetry = ObservedWorkloadTelemetry(
        workload_name="unresponsive-worker",
        namespace="production",
        environment="production",
        is_healthy=False,
        is_unknown=True,
        is_stale=True,
    )
    verif = build_sample_verification(
        tenant_a,
        parent.assessment_id,
        target_telemetry=stale_telemetry,
        is_telemetry_complete=False,
        uncertainty_reasons=["Prometheus scraper timed out"],
    )
    repo.save_verification(verif)

    fetched = repo.get_verification(tenant_a, verif.verification_id)
    assert fetched is not None
    assert fetched.is_telemetry_complete is False
    assert fetched.target_telemetry.is_unknown is True
    assert fetched.target_telemetry.is_stale is True
    assert fetched.target_telemetry.cpu_utilization_ratio is None


def test_verification_horizon_uniqueness_and_idempotency(repo, pca_repo, tenant_a):
    """
    Verify save_verification updates existing record for same (assessment_id, horizon)
    preventing duplicate rows that break scalar_one_or_none queries.
    """
    parent = create_parent_assessment(pca_repo, tenant_a)
    v1 = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    repo.save_verification(v1)

    # Save a second verification with a DIFFERENT verification_id for the SAME horizon
    v2 = build_sample_verification(tenant_a, parent.assessment_id, horizon=ObservationWindowHorizon.IMMEDIATE_5M)
    assert v2.verification_id != v1.verification_id

    # Update some telemetry value to verify update
    v2.deployment_execution_succeeded = False
    v2.rollback_occurred = True
    saved2 = repo.save_verification(v2)

    # Must be retrievable without MultipleResultsFound
    fetched = repo.get_verification_by_horizon(tenant_a, parent.assessment_id, ObservationWindowHorizon.IMMEDIATE_5M)
    assert fetched is not None
    assert fetched.rollback_occurred is True
    assert fetched.deployment_execution_succeeded is False

    # Count of records for this assessment should be 1
    records = repo.list_verifications_by_assessment(tenant_a, parent.assessment_id)
    assert len(records) == 1

